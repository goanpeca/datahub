# Copyright 2021 Acryl Data, Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.

from unittest.mock import Mock

from datahub_actions.plugin.source.kafka.kafka_event_source import KafkaEventSource


def test_close_commits_offsets_before_closing_consumer_when_async_enabled() -> None:
    # With async_commit_enabled=True (the default), ack() calls _store_offsets which
    # only updates the local offset store; the actual commit happens asynchronously
    # every auto.commit.interval.ms. On graceful shutdown, consumer.close() does NOT
    # reliably flush stored offsets in librdkafka. Without an explicit final commit,
    # up to auto.commit.interval.ms of acked events get re-processed on next worker
    # boot — duplicates on every k8s rolling restart for non-idempotent actions.
    source = KafkaEventSource.__new__(KafkaEventSource)
    source.consumer = Mock()
    source._lag_monitor = None
    source.source_config = Mock()
    source.source_config.async_commit_enabled = True
    source.running = True

    source.close()

    method_names = [call[0] for call in source.consumer.method_calls]
    assert "commit" in method_names, (
        "Expected explicit commit before close to flush staged offsets"
    )
    assert "close" in method_names
    assert method_names.index("commit") < method_names.index("close"), (
        "commit must be called before close"
    )
    commit_call = next(
        call for call in source.consumer.method_calls if call[0] == "commit"
    )
    assert commit_call.kwargs.get("asynchronous") is False, (
        "Final commit must be synchronous so close() blocks until offsets are persisted"
    )
