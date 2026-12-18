#!/bin/sh
# AWS credential_process for the buildpool-operator IAM user. The login
# Keychain item holds the process JSON ({"Version": 1, "AccessKeyId": ...,
# "SecretAccessKey": ...}). The buildpool profile assumes the buildpool role
# with it, so the controller needs no interactive aws login.
exec /usr/bin/security find-generic-password -s dev.buildpool.aws-operator \
    -a "$(/usr/bin/id -un)" -w "$HOME/Library/Keychains/login.keychain-db"
