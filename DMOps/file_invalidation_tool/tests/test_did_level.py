"""Regression tests for DID classification (dmwm/CMSRucio#1081).

Run from file_invalidation_tool/: python3 -m unittest discover tests
"""
import os
import sys
import tempfile
import types
import unittest
from unittest.mock import patch

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'src'))

from did_level import batch_did_level, did_level  # noqa: E402

DOTTED_DATASET = '/PhysicsProcesses_LM6_Summer11_428_request/MG5_v.1.3.2_LM6_Summer11_428_RECO_v1/USER'
PLAIN_DATASET = '/Example/Processing/AOD'
DOTTED_BLOCK = DOTTED_DATASET + '#0c7d1e2a-1234-4cde-9f00-abcdef012345'
LFN = '/store/data/Run2018D/SingleMuon/AOD/12Nov2019_UL2018-v6/230000/6FF8CCD6-12D2-6440-85C0-0657A35C8DE1.root'


class DidLevelTests(unittest.TestCase):

    def test_levels(self):
        self.assertEqual(did_level(PLAIN_DATASET), 'container')
        self.assertEqual(did_level(DOTTED_DATASET), 'container')
        self.assertEqual(did_level(DOTTED_BLOCK), 'dataset')
        self.assertEqual(did_level(PLAIN_DATASET + '#abc'), 'dataset')
        self.assertEqual(did_level(LFN), 'file')

    def test_dotted_and_plain_datasets_form_one_container_batch(self):
        self.assertEqual(batch_did_level([PLAIN_DATASET, DOTTED_DATASET]), 'container')

    def test_mixed_levels_are_rejected(self):
        for batch in ([DOTTED_DATASET, LFN], [DOTTED_DATASET, DOTTED_BLOCK], [LFN, DOTTED_BLOCK]):
            with self.assertRaises(ValueError):
                batch_did_level(batch)

    def test_empty_batch(self):
        self.assertIsNone(batch_did_level([]))


class CheckArgumentsTests(unittest.TestCase):
    """check_arguments() in global mode, with the DBS/Rucio clients stubbed out."""

    @classmethod
    def setUpClass(cls):
        stubs = {
            'pandas': {},
            'invalidate_dbs': {'invalidate_datasets': None, 'invalidate_files': None},
            'integrity_validation': {'checksum_invalidate_dids': None},
            'invalidate_rucio': {'main': None},
        }
        cls._saved = {name: sys.modules.get(name) for name in stubs}
        for name, attrs in stubs.items():
            module = types.ModuleType(name)
            module.__dict__.update(attrs)
            sys.modules[name] = module
        sys.modules.pop('run_invalidations', None)
        import run_invalidations
        cls.run_invalidations = run_invalidations

    @classmethod
    def tearDownClass(cls):
        sys.modules.pop('run_invalidations', None)
        for name, module in cls._saved.items():
            if module is None:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = module

    def level(self, dids):
        with tempfile.NamedTemporaryFile('w', suffix='.txt', delete=False) as f:
            f.write('\n'.join(dids) + '\n')
        self.addCleanup(os.unlink, f.name)
        with patch.object(self.run_invalidations, 'glob', return_value=[f.name]), \
                patch.object(sys, 'argv', ['run_invalidations.py', 'global', '--reason', 'test']):
            return self.run_invalidations.check_arguments()[2]

    def test_dotted_dataset_takes_the_container_path(self):
        self.assertEqual(self.level([DOTTED_DATASET]), 'container')

    def test_dotted_and_plain_datasets_in_one_batch(self):
        self.assertEqual(self.level([PLAIN_DATASET, DOTTED_DATASET]), 'container')

    def test_files_and_blocks_take_their_own_paths(self):
        self.assertEqual(self.level([LFN]), 'file')
        self.assertEqual(self.level([DOTTED_BLOCK]), 'dataset')


if __name__ == '__main__':
    unittest.main()
