from rest_framework.views import APIView
from rest_framework.response import Response
from rest_framework.parsers import MultiPartParser, JSONParser
from rest_framework import status, serializers
from rest_framework.renderers import JSONRenderer, TemplateHTMLRenderer
from django.core.paginator import Paginator
from concurrent.futures import ThreadPoolExecutor
from .models import FileInvalidationRequests
from .request_creation import create_request, RequestCreationBusy
from django.shortcuts import render
from django.conf import settings
from django.views.generic import TemplateView
from .utils import *
from django.db.models import Count, CharField, Value, F, Case, When, IntegerField, Min
from django.db.models.functions import StrIndex, Substr
from django.db import transaction
from django.utils.safestring import mark_safe
import logging
import uuid
import re

executor = ThreadPoolExecutor(max_workers=2)

def include_link(reason: str):
    pattern=r'([A-Z]{4,}\-\d{1,})'
    replacement = r'<a href="https://its.cern.ch/jira/browse/\1" target="_blank">\1</a>'
    return re.sub(pattern,replacement,reason)


# Statuses meaning a request is not finished yet, so it cannot be retried.
ACTIVE_STATUSES = ('waiting_approval', 'approved', 'queued', 'in_progress')


def retry_blocker(rows, username):
    """
    Why `username` may not retry the failed rows of a request, or None if they may.

    A request that was approved once can be re-run by its requester without a new
    approval: only its failed rows are retried, with the same mode, RSE and options that
    were approved. Dry runs need no approval, so they are simply submitted again.
    """
    first = rows.first()
    if first is None:
        return 'Request not found'
    if username != first.request_user:
        return f'Only the requester ({first.request_user}) can retry this request'
    if first.dry_run:
        return 'Dry runs need no approval: submit the dry run again instead'
    if not first.approve_user:
        return 'This request was never approved, so it cannot be retried'
    active = rows.filter(status__in=ACTIVE_STATUSES).values_list('status', flat=True).distinct()
    if active:
        return f"The request is not finished yet (rows in status: {', '.join(sorted(active))})"
    if not rows.filter(status='failed').exists():
        return 'There are no failed rows to retry'
    return None


def retry_failed_rows(request_id, username):
    """Send the failed rows of a request back to the queue. Returns (message, http_status)."""
    with transaction.atomic():
        rows = FileInvalidationRequests.objects.select_for_update().filter(request_id=request_id)
        blocker = retry_blocker(rows, username)
        if blocker:
            code = status.HTTP_404_NOT_FOUND if blocker == 'Request not found' else status.HTTP_403_FORBIDDEN
            return blocker, code
        failed = rows.filter(status='failed')
        # Successful rows get their mode rewritten to a label (e.g. 'rucio_only'), so the
        # options to re-run with are taken from a failed row.
        template = failed.first()
        retried = failed.update(status='approved')
    logging.info(f'{username} retried {retried} failed rows of request {request_id}')

    try:
        message = process_invalidation(
            request_id, template.reason, dry_run=template.dry_run, mode=template.mode, rse=template.rse,
            to_process='approved', global_invalidate_last_replicas=template.global_invalidate_last_replicas)
    except Exception as e:
        logging.exception(f'Could not start the retry of request {request_id}')
        return (f'{retried} failed rows were sent back to the queue, but the job could not be started now '
                f'({e}); the queue processor will try again.'), status.HTTP_500_INTERNAL_SERVER_ERROR
    return f'Retrying {retried} failed rows. {message}', status.HTTP_200_OK

def covered_message(covered):
    """Tell the submitter which entries were left out, and which requests cover them."""
    if not covered:
        return ""
    by_request = {}
    for request_id, row_status in covered.values():
        by_request.setdefault(str(request_id), set()).add(row_status)
    parts = [f"{rid} ({', '.join(sorted(statuses))})" for rid, statuses in sorted(by_request.items())]
    message = f"{len(covered)} entries were not added because earlier requests already cover them: {'; '.join(parts)}."
    statuses = set().union(*by_request.values())
    if 'in_progress' in statuses:
        message += ' Please wait 5min for the CronJob to update it on the database.'
    if 'waiting_approval' in statuses:
        message += ' Please ask DMOps to approve the invalidation.'
    return message


class FileInvalidationRequestSerializer(serializers.Serializer):
    reason = serializers.CharField(required=True,help_text="Enter the reason for the file invalidation request.")
    file_content = serializers.CharField(required=True,
                                        style={
                                            "base_template": "textarea.html",
                                            "rows":8,
                                            "cols":100,
                                            "resize": "none"},
                                        help_text="Please enter the list of DIDs to be invalidated. The file content should be a list of DIDs of the same type without the scope prefix, one per line.")
    dry_run = serializers.BooleanField(required=False, default=False)
    mode = serializers.ChoiceField(choices=['global','local','dbs-only','rucio-only'],allow_blank=False)
    rse = serializers.CharField(required=False,help_text="ONLY FOR LOCAL MODE. The RSE at which the list of files should be invalidated.")
    global_invalidate_last_replicas = serializers.BooleanField(
        initial=False,required=False, default=False,
        help_text="ONLY FOR LOCAL MODE. If set to True, files with their last available replica under invalidation will be invalidated globally."
    )

    def validate(self,data):
        mode = data.get('mode')
        rse = data.get('rse')
        global_invalidate_last_replicas = data.get('global_invalidate_last_replicas',False)

        if mode == 'global' and rse:
            raise serializers.ValidationError({'rse':"RSE must be empty when mode is 'global'"})

        if mode == 'local' and not rse:
            raise serializers.ValidationError({'rse':"RSE is required when mode is 'local'"})
        
        if global_invalidate_last_replicas and mode != 'local':
            raise serializers.ValidationError({'global_invalidate_last_replicas':" This option it's only allowed when the mode is set to 'local'."})

        file_content = data.get('file_content')
        if 'cms:/' in file_content:
            raise serializers.ValidationError({'file_content':"Scope should not be part of the file contents."})

        return data

class HomeView(TemplateView):
    template_name = 'fi_manager/home.html'

class FileInvalidationRequestsView(APIView):
    serializer_class = FileInvalidationRequestSerializer
    parser_classes = [MultiPartParser, JSONParser]
    renderer_classes = [TemplateHTMLRenderer, JSONRenderer]
    template_name = 'fi_manager/upload.html'

    def get_serializer_class(self, *args, **kwargs):
        return self.serializer_class(*args, **kwargs)

    def get(self, request):
        if self.request.accepted_renderer.format == 'html':
            return render(self.request, self.template_name)
        else:
            return Response(
                [{"POST": "Upload file invalidation requests"}],
                status=status.HTTP_200_OK
            )

    def post(self, request, *args, **kwargs):
        serializer = FileInvalidationRequestSerializer(data=request.data)
        if serializer.is_valid():
            reason = serializer.validated_data['reason']
            file_lines = serializer.validated_data['file_content']
            dry_run = serializer.validated_data['dry_run']
            mode = serializer.validated_data['mode']
            if mode == 'local':
                rse = serializer.validated_data['rse']
            else:
                rse = None
            global_invalidate_last_replicas = serializer.validated_data['global_invalidate_last_replicas']
        else:
            return Response(serializer.errors, status=status.HTTP_400_BAD_REQUEST)
        
        file_lines = file_lines.splitlines()
        request_id = uuid.uuid4()
        logging.info({k: v for k, v in request.META.items() if k.startswith("HTTP_") or k == "REMOTE_USER"})
        user = get_cern_username(request)

        file_lines = [f.strip().replace('cms:/store','/store') for f in file_lines]
        file_lines = [f for f in file_lines if f]
        try:
            cnt, covered = create_request(
                file_lines, request_id, status='queued' if dry_run else 'waiting_approval', mode=mode,
                dry_run=dry_run, reason=reason, rse=rse,
                global_invalidate_last_replicas=global_invalidate_last_replicas, request_user=user)
        except RequestCreationBusy:
            return Response({"message": "Another request is being created; please submit again in a minute."},
                            status=status.HTTP_503_SERVICE_UNAVAILABLE)

        raw_file_message = ""
        already_serviced_files = covered_message(covered)
        existing_request_ids = sorted({str(rid) for rid, _ in covered.values()})
        if cnt == 0 and len(existing_request_ids) == 1:
            # Everything was already requested (e.g. a resubmission after a lost response):
            # point the caller at that request instead of an id that was never created.
            request_id = existing_request_ids[0]

        job_message = ""
        if cnt>0:
            if dry_run:
                logging.info(f'Processing dry_run request id {request_id}...')
                job_message = process_invalidation(request_id, reason, dry_run=dry_run, mode=mode, rse=rse,to_process="queued",global_invalidate_last_replicas=global_invalidate_last_replicas) or ""
            elif (user in settings.AUTO_APPROVE_USERS
                  and settings.AUTO_APPROVE_REASON_MARKER in reason
                  and cnt < settings.AUTO_APPROVE_MAX_ENTRIES):
                logging.info(f'Auto-approving request id {request_id} from {user} ({cnt} entries < {settings.AUTO_APPROVE_MAX_ENTRIES}).')
                FileInvalidationRequests.objects.filter(request_id=request_id, status='waiting_approval').update(status='approved', approve_user='auto-approved')
                # Ticket must exist before process_invalidation transitions it
                try:
                    create_ticket_for_invalidation(request_id)
                except Exception as e:
                    logging.warning(f"The Jira ticket for {request_id} was not created.", exc_info=e)
                try:
                    job_message = process_invalidation(request_id, reason, dry_run=dry_run, mode=mode, rse=rse, to_process="approved", global_invalidate_last_replicas=global_invalidate_last_replicas) or ""
                except Exception as e:
                    logging.error(f"Auto-approved invalidation {request_id} failed to start.", exc_info=e)
                    return Response({"message": f"Error processing auto-approved invalidation: {str(e)}", "request_id": f"{request_id}"},
                                    status=status.HTTP_500_INTERNAL_SERVER_ERROR)
            else:
                logging.info(f'{cnt} of {len(file_lines)} files were created in the database with waiting_approval status.')
                try:
                    executor.submit(send_approval_alert, request_id)
                    executor.submit(create_ticket_for_invalidation, request_id)
                except Exception as e:
                    logging.warning(f"The approval alert for {request_id} was not sent.",exc_info=e)


        response_message = ' '.join(m for m in [job_message, raw_file_message + already_serviced_files] if m)

        return Response({"message": response_message,
                         "request_id": f"{request_id}",
                         "num_files": f"{cnt}",
                         "existing_request_ids": existing_request_ids,
                         "actions": [
                                {
                                    "url": f"https://file-invalidation.app.cern.ch/api/query/{request_id}",
                                    "description": "View request details."
                                },
                                {
                                    "url": f"https://file-invalidation.app.cern.ch/api/approve/{request_id}",
                                    "description": "Ask a data management operator to approve the invalidation request."
                                }
                            ]}, status=status.HTTP_200_OK)

class FileQueryView(APIView):
    renderer_classes = [TemplateHTMLRenderer, JSONRenderer]
    template_name = 'fi_manager/query.html'
    grouped_template_name = 'fi_manager/groupedquery.html'

    

    def post(self, request, request_id=None, *args, **kwargs):
        """Retry the failed rows of one request (requester only, no new approval)."""
        if request_id is None or request.data.get('action', 'retry').lower() != 'retry':
            return Response({"message": "POST /query/<request_id> with action=retry"}, status=status.HTTP_400_BAD_REQUEST)
        message, code = retry_failed_rows(request_id, get_cern_username(request))
        if self.request.accepted_renderer.format == 'html':
            return self.get(request, request_id, message=message)
        return Response({"message": message}, status=code)

    def get(self, request, request_id=None, *args, message=None, **kwargs):
        file_status = request.query_params.get("status")
        file_request_id = request_id or request.query_params.get("request_id")
        job_id = request.query_params.get("job_id")
        file_name_regex = request.query_params.get("file_name_regex")
        reason_regex = request.query_params.get("reason_regex")
        request_user = request.query_params.get("request_user")
        approve_user = request.query_params.get("approve_user")
        files = FileInvalidationRequests.objects.all()
        
        if file_request_id:
            files = files.filter(request_id=file_request_id)

        if job_id:
            files = files.filter(job_id=job_id)

        if file_status:
            files = files.filter(status=file_status)

        if file_name_regex:
            files = files.filter(file_name__regex=file_name_regex)

        if reason_regex:
            files = files.filter(reason__regex=reason_regex)

        if request_user:
            files = files.filter(request_user=request_user)

        if approve_user:
            files = files.filter(approve_user=approve_user)

        grouped = files.values('request_id').distinct().count()>1

        status_order = ['aborted', 'failed', 'in_progress', 'queued', 'waiting_approval', 'success']
        ordering = Case(
                *[When(status=status, then=Value(i)) for i, status in enumerate(status_order)],
                default=Value(len(status_order)), # Put any unknown statuses at the end
                output_field=IntegerField(),
            )

        if grouped:
            group = files.annotate(
                delimiter_position=StrIndex('reason',Value('- Request aborted')),
                truncated_reason = Case(
                    # Check if the delimiter was found (StrIndex returns > 0 if found)
                    When(delimiter_position__gt=0, then=Substr('reason', Value(1), F('delimiter_position') - 1)),
                    # If delimiter not found (delimiter_position is 0), use the original reason
                    default=F('reason'),
                    output_field=CharField() # Ensure the resulting field is a character field
                ),
                submitted_at_date=Min('submitted_date'),
            ).values(
                'request_id','status','mode','rse','dry_run','global_invalidate_last_replicas','truncated_reason','request_user','approve_user','job_id','submitted_at_date'
                ).annotate(
                    total_objects=Count('id'),
                    status_priority=ordering
                ).order_by(
                    'status_priority','submitted_at_date','-total_objects','request_id')
            
            data = list(group)
            for obj in data:
                obj['truncated_reason'] = mark_safe(include_link(obj['truncated_reason']))

        else:
            data = [{"request_id": f.request_id, "file_name": f.file_name, "status": f.status,"mode":f.mode,"dry_run":f.dry_run,"reason": mark_safe(include_link(f.reason)),"job_id":f.job_id,"logs":f.logs,"rse":f.rse,"global_invalidate_last_replicas":f.global_invalidate_last_replicas,"request_user":f.request_user,"approve_user":f.approve_user,'submitted_date':f.submitted_date} for f in files]

        items_per_page = 10 if grouped else 50
        paginator = Paginator(data, items_per_page) 
        page_number = int(self.request.GET.get('page')) if self.request.GET.get('page') else 1
        page_obj = paginator.get_page(page_number)
        custom_range = page_obj.paginator.get_elided_page_range(page_number, on_each_side=4, on_ends=3)

        context = {'grouped': grouped, 'data': page_obj.object_list, "page_obj":page_obj, "is_paginated": page_obj.has_other_pages(),'page_range': custom_range, 'total_objects':len(data), 'message': message}
        if file_request_id and not grouped:
            # Decided on the whole request, not on the rows the page filters show
            request_rows = FileInvalidationRequests.objects.filter(request_id=file_request_id)
            context['can_retry'] = retry_blocker(request_rows, get_cern_username(request)) is None
            context['failed_count'] = request_rows.filter(status='failed').count()
        if self.request.accepted_renderer.format == 'html':
            return render(self.request, self.grouped_template_name if context["grouped"] else self.template_name, context)
        else:
            return Response(data, status=status.HTTP_200_OK)


class InvalidationApproval(APIView):
    renderer_classes = [TemplateHTMLRenderer, JSONRenderer]
    template_name = 'fi_manager/approve.html'
    
    def get(self, request, request_id):
        files = FileInvalidationRequests.objects.filter(request_id=request_id)

        data = [{"request_id": f.request_id, "file_name": f.file_name, "status": f.status, "mode": f.mode, "dry_run": f.dry_run, "reason": mark_safe(include_link(f.reason)), "job_id": f.job_id, "logs": f.logs, "request_user": f.request_user} for f in files]

        items_per_page = 50
        paginator = Paginator(data, items_per_page) 
        page_number = int(self.request.GET.get('page')) if self.request.GET.get('page') else 1
        page_obj = paginator.get_page(page_number)
        custom_range = page_obj.paginator.get_elided_page_range(page_number, on_each_side=4, on_ends=3)

        context = {'data': page_obj.object_list, "page_obj":page_obj, "is_paginated": page_obj.has_other_pages(),'page_range': custom_range, 'total_objects':files.count()}    
        if self.request.accepted_renderer.format == 'html':
            return render(self.request, self.template_name, context)
        else:
            return Response(data, status=status.HTTP_200_OK)

    
    def post(self, request, request_id):
        files = FileInvalidationRequests.objects.filter(request_id=request_id)

        if not files.exists():
            return Response({"message":f"Files with request_id {request_id} not found"},
                            status=status.HTTP_404_NOT_FOUND)
        
        approve_user = get_cern_username(request)
        request_user = files.first().request_user
        action = request.data.get('action', 'approve').lower()

        if action == 'decline':
            # Requesters may withdraw their own request; anyone else must be DMOps.
            if approve_user != request_user and not user_has_permissions(approve_user):
                return Response({"message": "Only the requester or a member of cms-dm-ops-core-team can decline this request"},
                                status=status.HTTP_403_FORBIDDEN)
        elif action == 'approve':
            if approve_user == request_user:
                return Response({"message": "Approval user cannot be the same as request user"},
                                status=status.HTTP_403_FORBIDDEN)
            if not user_has_permissions(approve_user):
                return Response({"message": "Approval user must be part of cms-dm-ops-core-team"},
                                status=status.HTTP_403_FORBIDDEN)

        if action == 'decline':
            files.delete()  # Removes all objects with this request_id
            update_ticket(request_id=request_id,new_status=JiraStatus.REJECTED)
            return Response({
                "message": f"Request {request_id} has been declined and removed from the database."
            }, status=status.HTTP_200_OK)
        elif action == 'approve':
            updated = files.update(status="approved",approve_user=approve_user)
            reason = files.first().reason
            dry_run = files.first().dry_run
            mode = files.first().mode
            rse = files.first().rse
            global_invalidate_last_replicas = files.first().global_invalidate_last_replicas

            try:
                response_message = process_invalidation(request_id, reason, dry_run=dry_run, mode=mode, rse=rse,to_process="approved",global_invalidate_last_replicas=global_invalidate_last_replicas)
                return Response({"message": response_message,
                                "actions": [
                                    {
                                        "url": f"https://file-invalidation.app.cern.ch/api/query/{request_id}",
                                        "description": "View invalidation job details."
                                    }
                                ]}, status=status.HTTP_200_OK)

            except Exception as e:
                return Response({"message": f"Error processing invalidation: {str(e)}"}, 
                            status=status.HTTP_500_INTERNAL_SERVER_ERROR)
        else:
            return Response({"message": "Invalid action. Use 'approve' or 'decline'."}, 
                        status=status.HTTP_400_BAD_REQUEST)