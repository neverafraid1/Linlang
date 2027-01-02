#!/bin/sh
# Emit an initial byte for progressive startup readiness, then stay alive until cancelled.
printf 'x'
kill -STOP $$
