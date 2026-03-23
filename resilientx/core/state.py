import abc
import time
from enum import Enum
from typing import Optional, Any

class StateProvider(abc.ABC):
    @abc.abstractmethod
    def get_state(self, service_name: str) -> str:
        pass
        
    @abc.abstractmethod
    def set_state(self, service_name: str, state: str) -> None:
        pass
        
    @abc.abstractmethod
    def get_failure_count(self, service_name: str) -> int:
        pass
        
    @abc.abstractmethod
    def increment_failure(self, service_name: str) -> int:
        pass
        
    @abc.abstractmethod
    def reset_failure(self, service_name: str) -> None:
        pass
        
    @abc.abstractmethod
    def get_last_failure_time(self, service_name: str) -> Optional[float]:
        pass
        
    @abc.abstractmethod
    def set_last_failure_time(self, service_name: str, timestamp: float) -> None:
        pass

    @abc.abstractmethod
    def check_rate_limit(self, service_name: str, limit: int, window: int) -> bool:
        """Checks if the service is within its rate limit. Returns True if allowed, False if exceeded."""
        pass

class InMemoryStateProvider(StateProvider):
    def __init__(self):
        # A simple nested struct to store state for different services
        self.store = {}
    
    def _init_service(self, service_name: str):
        if service_name not in self.store:
            self.store[service_name] = {
                "state": "closed",
                "failure_count": 0,
                "last_failure_time": None
            }
            
    def get_state(self, service_name: str) -> str:
        self._init_service(service_name)
        return self.store[service_name]["state"]
        
    def set_state(self, service_name: str, state: str) -> None:
        self._init_service(service_name)
        self.store[service_name]["state"] = state
        
    def get_failure_count(self, service_name: str) -> int:
        self._init_service(service_name)
        return self.store[service_name]["failure_count"]
        
    def increment_failure(self, service_name: str) -> int:
        self._init_service(service_name)
        self.store[service_name]["failure_count"] += 1
        return self.store[service_name]["failure_count"]
        
    def reset_failure(self, service_name: str) -> None:
        self._init_service(service_name)
        self.store[service_name]["failure_count"] = 0
        
    def get_last_failure_time(self, service_name: str) -> Optional[float]:
        self._init_service(service_name)
        return self.store[service_name]["last_failure_time"]
        
    def set_last_failure_time(self, service_name: str, timestamp: float) -> None:
        self._init_service(service_name)
        self.store[service_name]["last_failure_time"] = timestamp

    def check_rate_limit(self, service_name: str, limit: int, window: int) -> bool:
        self._init_service(service_name)
        now = time.time()
        
        if "rate_limit" not in self.store[service_name]:
            self.store[service_name]["rate_limit"] = []
            
        history = self.store[service_name]["rate_limit"]
        self.store[service_name]["rate_limit"] = [ts for ts in history if now - ts < window]
        
        if len(self.store[service_name]["rate_limit"]) >= limit:
            return False
            
        self.store[service_name]["rate_limit"].append(now)
        return True

class RedisStateProvider(StateProvider):
    def __init__(self, redis_url: str = "redis://localhost:6379/0"):
        import redis
        self.redis = redis.Redis.from_url(redis_url, decode_responses=True)
        
    def _key(self, service_name: str, field: str) -> str:
        return f"resilientx:cb:{service_name}:{field}"
        
    def get_state(self, service_name: str) -> str:
        val = self.redis.get(self._key(service_name, "state"))
        return val if val is not None else "closed"
        
    def set_state(self, service_name: str, state: str) -> None:
        self.redis.set(self._key(service_name, "state"), state)
        
    def get_failure_count(self, service_name: str) -> int:
        val = self.redis.get(self._key(service_name, "failure_count"))
        return int(val) if val is not None else 0
        
    def increment_failure(self, service_name: str) -> int:
        return self.redis.incr(self._key(service_name, "failure_count"))
        
    def reset_failure(self, service_name: str) -> None:
        self.redis.set(self._key(service_name, "failure_count"), 0)
        
    def get_last_failure_time(self, service_name: str) -> Optional[float]:
        val = self.redis.get(self._key(service_name, "last_failure_time"))
        return float(val) if val is not None else None
        
    def set_last_failure_time(self, service_name: str, timestamp: float) -> None:
        self.redis.set(self._key(service_name, "last_failure_time"), str(timestamp))

    def check_rate_limit(self, service_name: str, limit: int, window: int) -> bool:
        now = time.time()
        key = self._key(service_name, "rate_limit")
        
        with self.redis.pipeline() as pipe:
            pipe.zremrangebyscore(key, 0, now - window)
            pipe.zcard(key)
            results = pipe.execute()
            
        current_count = results[1]
        if current_count >= limit:
            return False
            
        with self.redis.pipeline() as pipe:
            pipe.zadd(key, {str(now): now})
            pipe.expire(key, window + 1)
            pipe.execute()
            
        return True
