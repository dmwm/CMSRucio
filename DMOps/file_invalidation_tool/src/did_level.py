"""DID classification shared by the invalidation modes.

Kept in step with did_level() in file_invalidation_server/fi_manager/process_jobs.py.
A file is an LFN (/store/... or *.root); a block (Rucio dataset) carries '#'; anything
else is a whole CMS dataset (Rucio container). Dots are not a file marker: processed
dataset names can contain them, e.g. /X/MG5_v.1.3.2_RECO_v1/USER.
"""


def did_level(did):
    if did.startswith('/store/') or did.endswith('.root'):
        return 'file'
    if '#' in did:
        return 'dataset'
    return 'container'


def batch_did_level(dids, error='All DIDs must be in the same level'):
    """The level shared by every DID of a batch; ValueError if they differ."""
    levels = {did_level(did) for did in dids}
    if len(levels) > 1:
        raise ValueError(error)
    return levels.pop() if levels else None
