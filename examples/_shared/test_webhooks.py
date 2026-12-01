"""Checks the signature helper against the Standard Webhooks spec's own test vector."""

import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import webhooks  # noqa: E402

SECRET = "whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw"
MSG_ID, TS, BODY = "msg_p5jXN8AQM9LWM0D4loKWxJek", 1614265330, b'{"test": 2432232314}'
SIGNATURE = "v1,g0hM9SsE+OTPJTGt/tmIKtSyZlE3uFJELVlNIOLJ1OE="


class Webhooks(unittest.TestCase):
    def headers(self, sig=SIGNATURE):
        return {"webhook-id": MSG_ID, "webhook-timestamp": str(TS), "webhook-signature": sig}

    def test_the_spec_vector(self):
        self.assertEqual(webhooks.sign(SECRET, MSG_ID, TS, BODY), SIGNATURE)
        webhooks.verify(SECRET, self.headers(), BODY, now=TS)

    def test_any_of_several_signatures_may_match(self):
        webhooks.verify(SECRET, self.headers("v1,bm90LXRoaXMtb25l " + SIGNATURE), BODY, now=TS)

    def test_a_changed_body_fails(self):
        with self.assertRaises(webhooks.InvalidSignature):
            webhooks.verify(SECRET, self.headers(), BODY + b" ", now=TS)

    def test_an_old_timestamp_fails(self):
        with self.assertRaises(webhooks.InvalidSignature):
            webhooks.verify(SECRET, self.headers(), BODY, now=TS + webhooks.TOLERANCE_SECONDS + 1)

    def test_a_missing_signature_fails(self):
        with self.assertRaises(webhooks.InvalidSignature):
            webhooks.verify(SECRET, {}, BODY)


if __name__ == "__main__":
    unittest.main(verbosity=2)
