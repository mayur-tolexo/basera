"""Starts the admission webhook on a free port and sends it the AdmissionReviews a router would."""

import os
import sys
import unittest

here = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [here, os.path.join(here, "..", "_shared")]
import admission_webhook  # noqa: E402
import webhooks  # noqa: E402

MIB = 1024 * 1024


def review(tenant, cpu=250, mib=256, cls=None, action="create"):
    return {"apiVersion": "basera.dev/v1", "kind": "AdmissionReview",
            "request": {"action": action, "tenant": tenant, "name": "a1", "class": cls,
                        "need": {"cpuMillis": cpu, "memoryBytes": mib * MIB},
                        "spec": {"class": cls} if cls else {}}}


class AdmissionWebhook(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.server = admission_webhook.make_server(os.path.join(here, "limits.json"), 0)
        cls.url = webhooks.start(cls.server)

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()

    def answer(self, body):
        status, r = webhooks.post(self.url, body)
        self.assertEqual(status, 200)
        self.assertEqual((r["apiVersion"], r["kind"]), ("basera.dev/v1", "AdmissionReview"))
        return r["response"]

    def test_within_the_tenant_limit_is_allowed(self):
        self.assertEqual(self.answer(review("acme", cpu=2000, mib=4096, cls="data")),
                         {"allowed": True, "reason": ""})

    def test_over_the_memory_limit_is_denied(self):
        r = self.answer(review("acme", mib=8192))
        self.assertFalse(r["allowed"])
        self.assertIn("4096Mi", r["reason"])

    def test_a_class_outside_the_list_is_denied(self):
        r = self.answer(review("acme", cls="gpu", action="start"))
        self.assertFalse(r["allowed"])
        self.assertIn("not gpu", r["reason"])

    def test_other_tenants_get_the_wildcard_limit(self):
        self.assertTrue(self.answer(review("globex", cpu=500))["allowed"])
        self.assertFalse(self.answer(review("globex", cpu=501))["allowed"])

    def test_wrong_kind_is_a_bad_request(self):
        status, _ = webhooks.post(self.url, {"apiVersion": "basera.dev/v1", "kind": "TokenReview"})
        self.assertEqual(status, 400)


if __name__ == "__main__":
    unittest.main(verbosity=2)
