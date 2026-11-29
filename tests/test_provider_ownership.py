"""Provider-lifetime drive ownership regression tests."""
import unittest

from provider_fixtures import load_provider
from importlib import import_module


class ProviderOwnershipTests(unittest.TestCase):
    def setUp(self):
        provider = self.enterContext(load_provider())
        self.module = import_module(provider.__name__ + ".provider_ownership")
        self.guard = self.module.ProviderDriveGuard()
        self.error = provider.DriveError
        self.device = "/dev/sr0"

    def test_initial_acquisition(self):
        token = self.guard.acquire(self.device)
        self.assertIsNotNone(token)
        self.guard.release(self.device, token)

    def test_duplicate_acquisition(self):
        token = self.guard.acquire(self.device)
        with self.assertRaises(self.error):
            self.guard.acquire(self.device)
        self.guard.release(self.device, token)

    def test_different_devices(self):
        first = self.guard.acquire(self.device)
        second = self.guard.acquire("/dev/sr1")
        self.assertIsNot(first, second)
        self.guard.release(self.device, first)
        self.guard.release("/dev/sr1", second)

    def test_wrong_token(self):
        token = self.guard.acquire(self.device)
        with self.assertRaises(self.error):
            self.guard.release(self.device, object())
        with self.assertRaises(self.error):
            self.guard.acquire(self.device)
        self.guard.release(self.device, token)

    def test_correct_release_allows_reacquisition(self):
        first = self.guard.acquire(self.device)
        self.guard.release(self.device, first)
        second = self.guard.acquire(self.device)
        self.assertIsNot(first, second)
        self.guard.release(self.device, second)

    def test_obsolete_token_cannot_release_new_owner(self):
        first = self.guard.acquire(self.device)
        self.guard.release(self.device, first)
        second = self.guard.acquire(self.device)
        with self.assertRaises(self.error):
            self.guard.release(self.device, first)
        with self.assertRaises(self.error):
            self.guard.acquire(self.device)
        self.guard.release(self.device, second)

    def test_unowned_device_rejects_release(self):
        for token in (None, object()):
            with self.subTest(token=token):
                with self.assertRaises(self.error):
                    self.guard.release(self.device, token)

    def test_token_cannot_release_different_device(self):
        first = self.guard.acquire(self.device)
        second = self.guard.acquire("/dev/sr1")
        with self.assertRaises(self.error):
            self.guard.release("/dev/sr1", first)
        with self.assertRaises(self.error):
            self.guard.acquire("/dev/sr1")
        self.guard.release(self.device, first)
        self.guard.release("/dev/sr1", second)

    def test_module_singleton_shared_by_cached_imports(self):
        again = import_module(self.module.__name__)
        guard = self.module.PROVIDER_DRIVE_GUARD
        self.assertIs(again.PROVIDER_DRIVE_GUARD, guard)
        token = guard.acquire(self.device)
        try:
            with self.assertRaises(self.error):
                again.PROVIDER_DRIVE_GUARD.acquire(self.device)
        finally:
            guard.release(self.device, token)
