"""incremental_etl — production incremental ETL for learner course allocations.

Usage::

    from incremental_etl import IncrementalETL
    etl = IncrementalETL()
    stats = await etl.run_etl()

No side effects on import — logging and connections are deferred to the
``IncrementalETL`` constructor.
"""

from incremental_etl.incremental_etl import IncrementalETL, OptimizedIncrementalETL
from incremental_etl.models import AllocationKey, ETLRunError, SourceResult
from incremental_etl.scheduler import ScheduledETL

__all__ = [
    "IncrementalETL",
    "OptimizedIncrementalETL",
    "ScheduledETL",
    "ETLRunError",
    "SourceResult",
    "AllocationKey",
]
