"""Online Redis migration support for Socket.IO async deployments.

This package adds a *live* Redis backend cut-over to the standard
``python-socketio`` :class:`socketio.AsyncRedisManager`.  A group of Socket.IO
workers can move from one Redis instance to another without dropping client
connections and without resetting Socket.IO session ids (SIDs), namespaces,
room memberships or in-flight acknowledgement state.

Public entry points:

* :class:`MigratableAsyncRedisManager` -- drop-in replacement for
  ``AsyncRedisManager`` with migration support.
* :class:`MigrationError` -- raised when a migration step cannot be started or
  completed.
* :func:`build_manager` -- small factory used by the example worker.
"""

from .manager import (
    MigratableAsyncRedisManager,
    MigrationError,
    MigrationState,
    build_manager,
)
from .review_events import (
    ChangeFeed,
    ReviewEventStore,
    ReviewSubscriptionStore,
    SubscriptionError,
    SubscriptionNotFound,
    SubscriptionStore,
    SubscriptionValidationError,
)
from .review_ledger import (
    CompactionError,
    ExportLimitError,
    ExportNotFound,
    LedgerError,
    ReviewLedger,
)
from .review_queue import (
    BatchNotPending,
    EnqueueRejected,
    QueueError,
    QueueValidationError,
    ReceiptNotFound,
    RequestConflict,
    ReviewQueue,
    ReviewQueueManager,
    ReviewQueueStore,
    SupervisorReviewQueue,
)

__all__ = [
    'MigratableAsyncRedisManager',
    'MigrationError',
    'MigrationState',
    'build_manager',
    'ReviewLedger',
    'LedgerError',
    'ExportLimitError',
    'ExportNotFound',
    'CompactionError',
    'ReviewQueue',
    'ReviewQueueManager',
    'SupervisorReviewQueue',
    'ReviewQueueStore',
    'QueueError',
    'QueueValidationError',
    'EnqueueRejected',
    'BatchNotPending',
    'RequestConflict',
    'ReceiptNotFound',
    'ReviewEventStore',
    'SubscriptionStore',
    'ReviewSubscriptionStore',
    'ChangeFeed',
    'SubscriptionError',
    'SubscriptionNotFound',
    'SubscriptionValidationError',
]

__version__ = '1.0.0'
