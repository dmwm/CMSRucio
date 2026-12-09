from .models import FileInvalidationRequests
import tempfile
import os
import subprocess
import logging
import yaml
import uuid
import re
import time
from kubernetes import client, config
from django.core.mail import send_mail
from django.conf import settings
from django.db import connection
from contextlib import contextmanager
from jira import JIRA
from enum import Enum
import requests

current_dir = os.path.dirname(os.path.abspath(__file__))
src_dir = os.path.dirname(current_dir)
yaml_path = os.path.join(src_dir, 'controllers', 'job.yaml')

class JiraStatus(Enum):
    #Check JIRA transition ids
    UNDER_REVIEW = 151 #Waiting for approval
    APPROVED = 31
    IN_PROGRESS = 161 # In_progress
    DONE = 171
    REJECTED = 131
    FAILED = 181
    CANCELLED = 111 # Aborted

def get_cern_username(request):
        return (
            request.META.get("HTTP_X_FORWARDED_PREFERRED_USERNAME")
            or request.META.get("HTTP_X_FORWARDED_USER")
            or request.META.get("REMOTE_USER")
        )

def create_ticket_for_invalidation(request_id):
    jira_client = JIRA(server="https://its.cern.ch/jira/",token_auth=settings.JIRA_PAT)

    files = FileInvalidationRequests.objects.filter(request_id=request_id)

    request_user = files.first().request_user
    reason = files.first().reason
    original_issue = re.findall(pattern=r'(CMS(?:PROD|TRANSF|DM|TZ)\-\d+)',string=reason)
    count = files.count()
    dry_run = files.first().dry_run
    mode = files.first().mode
    rse = files.first().rse
    contains_raw = False

    file_names_plain = []
    for f in files:
        if '/RAW/' in f.file_name:
            contains_raw = True
        file_names_plain.append(f"\t\t- {f.file_name}")

    summary = f"{mode.title()} invalidation request {request_id}"
    file_preview = '\n'.join(f'- {f.file_name}' for f in files[:10])
    description = f"""
                *Request ID:* {request_id}
                *Reason:* {reason} 
                *Mode:* {mode} 
                *RSE:* {rse} 
                *Dry run:* {dry_run} 
                *Requested by:* [~{request_user}]
                *Number of files:* {count} 
                *Contains /RAW/:* {contains_raw} 
                *File names preview (up to 10 files):* {file_preview}

                _For more details see_ https://file-invalidation.app.cern.ch/api/query/{request_id}
                """

    new_issue = jira_client.create_issue(project='CMSDMAUTO', summary=summary,
                              description=description, issuetype={'name': 'Task'})

    jira_client.transition_issue(new_issue.key,JiraStatus.UNDER_REVIEW.value) 
    
    if len(original_issue)>0:
        link = jira_client.create_issue_link(type='was triggered by',inwardIssue=new_issue.key,outwardIssue=original_issue[0])

def update_ticket(request_id: str,new_status: JiraStatus, **kwargs):
    jira_client = JIRA(server="https://its.cern.ch/jira/",token_auth=settings.JIRA_PAT)
    try: 
        issues = jira_client.search_issues(f'summary ~ "{request_id}"')
        if len(issues)>0:
            issue = jira_client.search_issues(f'summary ~ "{request_id}"')[0]
            logging.info(f"Transitioning issue {issue} to Jira Status {new_status}. kwargs: {kwargs}")
            jira_client.transition_issue(issue.key,new_status)
            if new_status==JiraStatus.APPROVED.value and 'approve_user' in kwargs:
                approve_user = kwargs['approve_user']
                jira_client.add_comment(issue.key, f"Approved by: [~{approve_user}] ")
            return True
        else:
            return False
    except Exception as e:
        logging.warning(f"Jira issue corresponding to request_id {request_id} failed to be updated: {e}",exc_info=True)
        return False

def send_approval_alert(request_id):
    files = FileInvalidationRequests.objects.filter(request_id=request_id)

    request_user = files.first().request_user
    reason = files.first().reason
    reason = re.sub(r'(CMS(?:PROD|TRANSF|DM)\-\d+)',r'<a href="https://its.cern.ch/jira/browse/\1">\1</a>',reason)
    count = files.count()
    dry_run = files.first().dry_run
    mode = files.first().mode
    rse = files.first().rse
    contains_raw = False

    file_names_plain = []
    for f in files:
        if '/RAW/' in f.file_name:
            contains_raw = True
        file_names_plain.append(f"\t\t- {f.file_name}")

    plain_text_body = "\n".join([
        "A new file invalidation request has been submitted.",
        "",
        f"Request ID: {request_id}",
        f"Reason: {reason}",
        f"Mode: {mode}",
        f"RSE: {rse}",
        f"Dry run: {dry_run}",
        f"Requested by: {request_user}",
        f"Number of files: {count}",
        f"Contains /RAW/: {contains_raw}",
        "",
        "File names:",
        *file_names_plain,
    ])

    html_body = f"""
        <html>
        <body>
            <h2>A new file invalidation request has been submitted and awaits approval</h2>

            <p><b>Request ID:</b> <a href="https://file-invalidation.app.cern.ch/api/approve/{request_id}"> {request_id} </a> <br>
            <b>Reason:</b> {reason}<br>
            <b>Mode:</b> {mode}<br>
            <b>RSE:</b> {rse}<br>
            <b>Dry run:</b> {dry_run}<br>
            <b>Requested by:</b> {request_user}<br>
            <b>Number of files:</b> {count}<br>
            <b>Contains /RAW/?:</b> {contains_raw}</p>

            <p><b>File names preview (up to 10 files):</b></p>
            <ul>
            {''.join(f"<li>{f.file_name}</li>" for f in files[:10])}
            </ul>
        </body>
        </html>
        """
    

    # Send email
    send_mail(
        subject=f"[File Invalidation] A new file invalidation request has been submitted",
        message=plain_text_body,
        from_email=settings.DEFAULT_FROM_EMAIL,
        recipient_list=settings.ADMIN_EMAILS,
        html_message=html_body,
    )


INVALIDATION_JOB_PREFIX = 'file-invalidation-job-'
INVALIDATION_JOB_LOCK_NAME = 'fi_manager_invalidation_job_start'


@contextmanager
def invalidation_job_start_lock(timeout=30):
    """Cross-process lock around starting an invalidation job.

    Uses a MySQL named lock (GET_LOCK) so it works across web workers, pods and
    the queue cronjob. Yields True if the lock was acquired. On non-MySQL
    backends (local sqlite) it is a no-op that always yields True.
    """
    if connection.vendor != 'mysql':
        yield True
        return
    with connection.cursor() as cursor:
        cursor.execute("SELECT GET_LOCK(%s, %s)", [INVALIDATION_JOB_LOCK_NAME, timeout])
        acquired = cursor.fetchone()[0] == 1
    try:
        yield acquired
    finally:
        if acquired:
            with connection.cursor() as cursor:
                cursor.execute("SELECT RELEASE_LOCK(%s)", [INVALIDATION_JOB_LOCK_NAME])


def invalidation_job_running():
    """True if any file-invalidation job in the namespace has not finished yet.

    Kubernetes is used as the source of truth rather than the DB, because failed
    jobs never get their DB rows moved out of 'in_progress'.
    """
    try:
        config.load_incluster_config()
    except config.ConfigException:
        raise Exception("Could not configure kubernetes client")
    batch_v1 = client.BatchV1Api()
    jobs = batch_v1.list_namespaced_job(namespace="file-invalidation-tool")
    for job in jobs.items:
        if not job.metadata.name.startswith(INVALIDATION_JOB_PREFIX):
            continue
        conditions = {c.type: c.status for c in (job.status.conditions or [])}
        if conditions.get("Complete") != "True" and conditions.get("Failed") != "True":
            return True
    return False


def process_invalidation(request_id, reason, dry_run=True,mode='global',rse=None,to_process='approved',global_invalidate_last_replicas=False):
    file_records = FileInvalidationRequests.objects.filter(request_id=request_id,status=to_process)
    if file_records.count()==0:
        raise ValueError(f'There are no records in the db for the request_id: {request_id}')
    # Only the rows being started are touched: on a retry of failed rows, rows that
    # already succeeded must keep their status and job_id.
    row_ids = [record.id for record in file_records]
    list_of_files = [record.file_name for record in file_records]
    txt_content = '\n'.join(list_of_files)

    if not txt_content.strip():
        raise ValueError(f'The text file is empty.')
    
    if settings.LOCAL_TESTING:
        logging.info(f"Local testing, only creating objects in database")
        sent_requests = FileInvalidationRequests.objects.filter(id__in=row_ids)
        sent_requests.update(status="in_progress")
        job_unique_uuid = uuid.uuid4().hex[:8]
        sent_requests.update(job_id=job_unique_uuid)

        approve_user = sent_requests.first().approve_user
        return

    # All invalidation jobs share the same PVC and fixed intermediate file names,
    # so only one job may run at a time. The check + PVC write + job creation is
    # done under a DB lock so concurrent web workers / the queue cron can't race.
    with invalidation_job_start_lock() as acquired:
        if not acquired or invalidation_job_running():
            logging.info(f"An invalidation job is already running; request {request_id} stays '{to_process}' and will be started by the queue processor.")
            return (f'Another invalidation job is currently running. Request #{request_id} ({len(file_records)} files) '
                    f'is queued and will start automatically once the current job finishes.')

        pvc_mount_path = "/shared-data"
        if len(os.listdir(pvc_mount_path))>0:
            for entry in os.listdir(pvc_mount_path):
                os.remove(os.path.join(pvc_mount_path, entry))
        file_path = os.path.join(pvc_mount_path, f'temp_file_{str(request_id).replace("-","")}.txt')

        with open(file_path, "w") as temp_file:
            temp_file.write(txt_content)

        logging.info(f"File saved to: {file_path}.")
        job_unique_uuid = uuid.uuid4().hex[:8]
        status = create_job_from_yaml(
            filename=f'temp_file_{str(request_id).replace("-","")}.txt',
            reason=reason,
            filepath=file_path,
            job_id=job_unique_uuid,
            dry_run=dry_run,
            mode=mode,
            rse=rse,
            global_invalidate_last_replicas=global_invalidate_last_replicas
        )

        # On job creation, the files are sent to in_progress (or failed) status
        sent_requests = FileInvalidationRequests.objects.filter(id__in=row_ids)
        sent_requests.update(status=status)
        sent_requests.update(job_id=job_unique_uuid)

    approve_user = sent_requests.first().approve_user
    update_ticket(request_id=request_id,new_status=JiraStatus.APPROVED.value,approve_user=approve_user)


    if status=='in_progress':
        message = f'{len(sent_requests)}/{len(file_records)} files are being invalidated corresponding to request id #{request_id} and job id #{job_unique_uuid}.'
        update_ticket(request_id=request_id,new_status=JiraStatus.IN_PROGRESS.value) 
    else:
        message= f'File invalidation job has failed for request id #{request_id} and job id #{job_unique_uuid}'
        update_ticket(request_id=request_id,new_status=JiraStatus.FAILED.value)

        
    return message


def create_job_from_yaml(filename,reason,filepath,job_id,dry_run,mode,rse,global_invalidate_last_replicas):

    with open(yaml_path) as f:
        job_definition = yaml.safe_load(f)

    
    job_definition['metadata']['name'] = f"file-invalidation-job-{job_id}"

    if mode == 'global':
        arg_list = ["global","--reason", "$(REASON)", "--rucio-mode"]
    elif mode == 'local':
        arg_list = ["site-invalidation","--reason", "$(REASON)","--rse",f"{rse}","--rucio-mode"]
    elif mode == 'dbs-only':
        arg_list = ["only-dbs","--reason", "$(REASON)","--rucio-mode"]
    elif mode == 'rucio-only':
        arg_list = ["only-rucio","--reason", "$(REASON)","--rucio-mode"]


    if dry_run:
        arg_list.append("--dry-run")
        
    if global_invalidate_last_replicas:
        arg_list.append("--global-invalidate-last-replicas")

    job_definition['spec']['template']['spec']['containers'][0]['args'] = arg_list

    for container in job_definition['spec']['template']['spec']['containers']:
        for env in container['env']:
            if env['name'] == 'FILENAME':
                env['value'] = filename
            elif env['name'] == 'REASON':
                env['value'] = reason
            elif env['name'] == 'FILEPATH':
                env['value'] = filepath

    try:
        try:
            config.load_incluster_config()
        except config.ConfigException:
            raise Exception("Could not configure kubernetes client")
        batch_v1 = client.BatchV1Api()
        job = batch_v1.create_namespaced_job(namespace="file-invalidation-tool", body=job_definition)
        logging.info(f"Job {job.metadata.name} created successfully.")
        return 'in_progress'
    except client.exceptions.ApiException as e:
        logging.error(f"Error creating job: {e}")
        return 'failed'

def wait_for_job_completion(job_id, timeout=1000):
    job_name = f"file-invalidation-job-{job_id}"
    batch_v1 = client.BatchV1Api()
    start_time = time.time()
    while time.time() - start_time < timeout:
        job = batch_v1.read_namespaced_job(name=job_name,namespace='file-invalidation-tool')
        conditions = job.status.conditions
        if conditions:
            for condition in conditions:
                if condition.type == "Complete" and condition.status == "True":
                    return True
                if condition.type == "Failed" and condition.status == "True":
                    raise RuntimeError(f"Job {job_name} failed")
        time.sleep(2)
    raise TimeoutError(f"Timeout waiting for job {job_name} to complete")



def get_pod_logs(job_id):
    core_v1 = client.CoreV1Api()
    job_name = f'file-invalidation-job-{job_id}'
    label_selector = f"job-name={job_name}"

    wait_for_job_completion(job_id)
    
    namespace = 'file-invalidation-tool'
    pods = core_v1.list_namespaced_pod(namespace=namespace, label_selector=label_selector)

    for pod in pods.items:
        pod_name = pod.metadata.name
        logging.info(f"Fetching logs for pod: {pod_name}")
        
        try:
            pod_logs = core_v1.read_namespaced_pod_log(name=pod_name, namespace=namespace)
            logging.info(f"Logs from pod {pod_name}:\n{pod_logs}")
        except client.exceptions.ApiException as e:
            logging.error(f"Error fetching logs for pod {pod_name}: {e}")

def user_has_permissions(username: str):
    client_id = "fileinvalidation-group-authorization"
    client_secret = settings.GROUP_AUTHORIZATION_CLIENT_SECRET
    group_id = "cms-dm-ops-core-team"  
    keycloak_api_token_endpoint = "https://auth.cern.ch/auth/realms/cern/api-access/token"
    authzsvc_endpoint = "https://authorization-service-api.web.cern.ch/api/v1.0/"
    print("Getting API token...")
    try:
        token_resp = requests.post(
            keycloak_api_token_endpoint,
            data={
                "grant_type": "client_credentials",
                "client_id": client_id,
                "client_secret": client_secret,
                "audience": "authorization-service-api"
            },
            headers={"Content-Type": "application/x-www-form-urlencoded"}
        )
        token_resp.raise_for_status()
        api_token = token_resp.json()['access_token']
        print(f"Token received.\n")
    except Exception as e:
        print("Failed to get API token:", e)
        return False
        
    print("Getting current group members...")

    members_resp = requests.get(
        f"{authzsvc_endpoint}Group/{group_id}/members/identities",
        headers={"Authorization": f"Bearer {api_token}"}
    )
    try:
        group_members_data = members_resp.json()['data']
        allowed_users = [user['upn'] for user in group_members_data]
        if username in allowed_users:
            return True
        else:
            return False
    except Exception as e:
        print("Failed to get group members, falling back to denying permission", e)
        return False