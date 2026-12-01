"""Starts the auth webhook on a free port and sends it the TokenReviews a router would."""

import os
import sys
import unittest

here = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [here, os.path.join(here, "..", "_shared")]
import auth_webhook  # noqa: E402
import webhooks  # noqa: E402


def review(token):
    return {"apiVersion": "basera.dev/v1", "kind": "TokenReview", "request": {"token": token}}


class AuthWebhook(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.server = auth_webhook.make_server(os.path.join(here, "tokens.json"), 0)
        cls.url = webhooks.start(cls.server)

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()

    def test_known_token_names_tenant_and_extra(self):
        status, r = webhooks.post(self.url, review("demo-token-alice"))
        self.assertEqual(status, 200)
        self.assertEqual(r["apiVersion"], "basera.dev/v1")
        self.assertEqual(r["response"], {"authenticated": True, "tenant": "acme",
                                         "name": "alice", "platformAdmin": False,
                                         "extra": {"team": "research", "plan": "pro"}})

    def test_hashed_token_is_found(self):
        _, r = webhooks.post(self.url, review("demo-token-ci"))
        self.assertEqual(r["response"]["name"], "ci-bot")

    def test_platform_admin(self):
        _, r = webhooks.post(self.url, review("demo-token-ops"))
        self.assertTrue(r["response"]["platformAdmin"])

    def test_unknown_token_is_refused(self):
        status, r = webhooks.post(self.url, review("nobody"))
        self.assertEqual(status, 200)
        self.assertFalse(r["response"]["authenticated"])
        self.assertNotIn("tenant", r["response"])

    def test_wrong_protocol_is_a_bad_request(self):
        status, _ = webhooks.post(self.url, {"apiVersion": "v0", "request": {"token": "x"}})
        self.assertEqual(status, 400)


if __name__ == "__main__":
    unittest.main(verbosity=2)
