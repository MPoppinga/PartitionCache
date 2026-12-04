"""
Abstract base class for queue handlers.
"""

from abc import ABC, abstractmethod

from partitioncache.queue_handler.size_priority import QueuePriority


class AbstractQueueHandler(ABC):
    """
    Abstract class for queue handlers.
    Queue handlers are responsible for managing original query and query fragment queues
    for asynchronous query processing in the partition cache system.
    """

    @abstractmethod
    def __init__(self, **kwargs):
        """
        Initialize the queue handler.

        Args:
            **kwargs: Configuration parameters specific to the queue implementation
        """
        pass

    @abstractmethod
    def push_to_original_query_queue(self, query: str, partition_key: str, partition_datatype: str | None = None) -> bool:
        """
        Push an original query to the original query queue to be decomposed and recomposed into query variants.

        Args:
            query (str): The original query to be pushed to the original query queue.
            partition_key (str): The partition key for this query.
            partition_datatype (str): The datatype of the partition key (default: None).

        Returns:
            bool: True if the query was pushed successfully, False otherwise.
        """
        pass

    @abstractmethod
    def push_to_query_fragment_queue(
        self,
        query_hash_pairs: list[tuple[str, str]],
        partition_key: str,
        partition_datatype: str | None = None,
        cache_backend: str | None = None,
        size_priority: bool | None = None,
        queue_priority: QueuePriority | None = None,
    ) -> bool:
        """
        Push query variants (as (query, hash) pairs) directly to the query variant queue
        (persisted as the historical ``query_fragment_queue``).

        Args:
            query_hash_pairs (List[Tuple[str, str]]): List of (variant_query, hash) tuples to push to the variant queue.
            partition_key (str): The partition key for these query variants.
            partition_datatype (str): The datatype of the partition key (default: None).
            cache_backend (str): The cache backend to use for processing (default: None, uses processor config).
            size_priority (bool): Alias of ``queue_priority``: True is ``smallest_first``, False is ``none``.
            queue_priority (str): Which fragments of all queued queries pop first, in a queue with priorities:
                ``smallest_first``, ``largest_first`` or ``none`` (None: QUERY_QUEUE_PRIORITY, then
                QUERY_QUEUE_SIZE_PRIORITY, default ``smallest_first``). A queue without priorities ignores it.

        Returns:
            bool: True if all variants were pushed successfully, False otherwise.
        """
        pass

    @abstractmethod
    def pop_from_original_query_queue(self) -> tuple[str, str, str | None] | None:
        """
        Pop an original query from the original query queue.

        Returns:
            Tuple[str, str, str | None] or None: (query, partition_key, partition_datatype) tuple if available, None if queue is empty or error occurred.
            partition_datatype is None when the query was pushed without one.
        """
        pass

    @abstractmethod
    def pop_from_query_fragment_queue(self) -> tuple[str, str, str, str | None, str | None] | None:
        """
        Pop a query variant from the query variant queue (persisted as ``query_fragment_queue``).

        Returns:
            Tuple[str, str, str, str | None, str | None] or None: (variant_query, hash, partition_key, partition_datatype, cache_backend) tuple if available, None if queue is empty or error occurred.
            partition_datatype is None when the variant was pushed without one.
        """
        pass

    @abstractmethod
    def get_queue_lengths(self) -> dict:
        """
        Get the current lengths of both original query and query fragment queues.

        Returns:
            dict: Dictionary with 'original_query_queue' and 'query_fragment_queue' queue lengths.
        """
        pass

    @abstractmethod
    def clear_original_query_queue(self) -> int:
        """
        Clear the original query queue and return the number of entries cleared.

        Returns:
            int: Number of entries cleared from the original query queue.
        """
        pass

    @abstractmethod
    def clear_query_fragment_queue(self) -> int:
        """
        Clear the query fragment queue and return the number of entries cleared.

        Returns:
            int: Number of entries cleared from the query fragment queue.
        """
        pass

    @abstractmethod
    def clear_all_queues(self) -> tuple[int, int]:
        """
        Clear both original query and query fragment queues.

        Returns:
            Tuple[int, int]: (original_query_cleared, query_fragment_cleared) number of entries cleared.
        """
        pass

    @abstractmethod
    def close(self) -> None:
        """
        Close the queue handler and release any resources.
        """
        pass


class AbstractPriorityQueueHandler(AbstractQueueHandler):
    """
    Abstract class for priority-enabled queue handlers.
    Extends basic queue functionality with priority support.
    """

    @abstractmethod
    def push_to_original_query_queue_with_priority(self, query: str, partition_key: str, priority: int = 1, partition_datatype: str | None = None) -> bool:
        """
        Push an original query to the original query queue with specified priority.
        If the query already exists, increment its priority.

        Args:
            query (str): The original query to be pushed to the original query queue.
            partition_key (str): The partition key for this query.
            priority (int): Initial priority for the query (default: 1).
            partition_datatype (str): The datatype of the partition key (default: None).

        Returns:
            bool: True if the query was pushed/updated successfully, False otherwise.
        """
        pass

    @abstractmethod
    def push_to_query_fragment_queue_with_priority(
        self, query_hash_pairs: list[tuple[str, str]], partition_key: str, priority: int = 1, partition_datatype: str | None = None, cache_backend: str | None = None
    ) -> bool:
        """
        Push query variants with specified priority.
        If a variant already exists, increment its priority.

        Args:
            query_hash_pairs (List[Tuple[str, str]]): List of (variant_query, hash) tuples to push to the variant queue.
            partition_key (str): The partition key for these query variants.
            priority (int): Initial priority for the variants (default: 1).
            partition_datatype (str): The datatype of the partition key (default: None).
            cache_backend (str): The cache backend to use for processing (default: None, uses processor config).

        Returns:
            bool: True if all variants were pushed/updated successfully, False otherwise.
        """
        pass

    def push_to_original_query_queue(self, query: str, partition_key: str, partition_datatype: str | None = None) -> bool:
        """
        Default implementation using priority system with priority=1.
        """
        return self.push_to_original_query_queue_with_priority(query, partition_key, 1, partition_datatype)

    def push_to_query_fragment_queue(
        self,
        query_hash_pairs: list[tuple[str, str]],
        partition_key: str,
        partition_datatype: str | None = None,
        cache_backend: str | None = None,
        size_priority: bool | None = None,
        queue_priority: QueuePriority | None = None,
    ) -> bool:
        """
        Default implementation using priority system with priority=1; a handler that supports size priority overrides it.
        """
        return self.push_to_query_fragment_queue_with_priority(query_hash_pairs, partition_key, 1, partition_datatype, cache_backend)
