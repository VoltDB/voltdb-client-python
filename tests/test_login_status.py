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
sends. The server's answers come from a canned socket, so authenticate() reads
them as it reads a real connection.
"""

import struct
import unittest
from types import SimpleNamespace
from unittest import mock

import voltdbclient
from voltdbclient import FastSerializer

from test_serialization import _CannedSocket


def _message(body):
    """A length-prefixed message from the server."""
    return struct.pack(">i", len(body)) + body


def _refusal(status):
    """The server's answer to a refused login: version 0, then the status."""
    return _message(struct.pack(">bb", 0, status))


def _kerberos_handshake():
    """The server's side of a Kerberos handshake that ends with the final
    answer: its service principal name, then one token."""
    principal = b"service/volt@EXAMPLE.COM"
    service_name = struct.pack(">bbi", FastSerializer.AUTH_HANDSHAKE_VERSION, 4,  # AUTH_SERVICE_NAME
                               len(principal)) + principal
    token = struct.pack(">bb", FastSerializer.AUTH_HANDSHAKE_VERSION,
                        FastSerializer.AUTH_HANDSHAKE) + b"server-token"
    return _message(service_name) + _message(token)


class _GssContext:
    """Stands in for a gssapi security context: complete once it has taken the
    server's token."""

    def __init__(self, name, mech):
        self.complete = False

    def step(self, in_token):
        self.complete = in_token is not None
        return b"client-token"


_gssapi = SimpleNamespace(Name=lambda name, name_type: name,
                          NameType=SimpleNamespace(kerberos_principal=None),
                          SecurityContext=_GssContext,
                          MechType=SimpleNamespace(kerberos=None))


def _login(answer, kerberos=False):
    """Log in against a stand-in server that sends this answer."""
    fs = FastSerializer()  # host=None: no real connection
    fs.usekerberos = kerberos
    fs.socket = _CannedSocket(answer)
    with mock.patch.object(voltdbclient, "gssapi", _gssapi, create=True):
        fs.authenticate("carol", "pw")


class TestLoginStatus(unittest.TestCase):

    def assertLoginFails(self, answer, message, kerberos=False):
        with self.assertRaises(RuntimeError) as raised:
            _login(answer, kerberos)
        self.assertEqual(str(raised.exception), message)

    def test_a_locked_or_expired_account_is_named(self):
        self.assertLoginFails(_refusal(9), "Account is locked.")
        self.assertLoginFails(_refusal(10), "Account has expired.")

    def test_other_refusals(self):
        self.assertLoginFails(_refusal(-1), "Authentication failed.")
        self.assertLoginFails(_refusal(1), "Server has too many connections.")
        self.assertLoginFails(_refusal(99), "Authentication failed.")

    def test_a_locked_account_is_named_after_a_kerberos_handshake(self):
        self.assertLoginFails(_kerberos_handshake() + _refusal(9), "Account is locked.", kerberos=True)
        self.assertLoginFails(_kerberos_handshake() + _refusal(-1), "Authentication failed.", kerberos=True)


if __name__ == "__main__":
    unittest.main()
