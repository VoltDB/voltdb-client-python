#!/usr/bin/env python3
# This file is part of VoltDB.
# Copyright (C) 2026 Volt Active Data Inc.
#
# Permission is hereby granted, free of charge, to any person obtaining
# a copy of this software and associated documentation files (the
# "Software"), to deal in the Software without restriction, including
# without limitation the rights to use, copy, modify, merge, publish,
# distribute, sublicense, and/or sell copies of the Software, and to
# permit persons to whom the Software is furnished to do so, subject to
# the following conditions:
#
# The above copyright notice and this permission notice shall be
# included in all copies or substantial portions of the Software.
#
# THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND,
# EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF
# MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT.
# IN NO EVENT SHALL THE AUTHORS BE LIABLE FOR ANY CLAIM, DAMAGES OR
# OTHER LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE,
# ARISING FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR
# OTHER DEALINGS IN THE SOFTWARE.

"""
Offline tests of the messages the client gives for the login status the server
sends. A FastSerializer constructed with no host never opens a connection, so
the server's answer is fed straight into its read buffer.
"""

import unittest

from voltdbclient import FastSerializer


def _login(status):
    """Log in against a stand-in server that answers with this status byte."""
    fs = FastSerializer()
    fs.flush = lambda: None

    def answer():
        fs.read_buffer.clear()
        fs.read_buffer.append(bytes([0, status & 0xFF]))  # version, status
    fs.bufferForRead = answer
    fs.authenticate("carol", "pw")


class TestLoginStatus(unittest.TestCase):

    def assertLoginFails(self, status, message):
        with self.assertRaises(RuntimeError) as raised:
            _login(status)
        self.assertEqual(str(raised.exception), message)

    def test_a_locked_or_expired_account_is_named(self):
        self.assertLoginFails(9, "Account is locked.")
        self.assertLoginFails(10, "Account has expired.")

    def test_other_refusals(self):
        self.assertLoginFails(-1, "Authentication failed.")
        self.assertLoginFails(1, "Server has too many connections.")
        self.assertLoginFails(99, "Authentication failed.")


if __name__ == "__main__":
    unittest.main()
