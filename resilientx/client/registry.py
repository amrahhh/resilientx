import threading
import time
import json
from typing import Dict, Any, List, Optional
from ..core.state import StateProvider, InMemoryStateProvider, RedisStateProvider

class ServiceEntry:
    def __init__(self, name: str, config: Dict[str, Any], registry: 'ServiceRegistry' = None):
        self.name = name
        self.config = config
        self.registry = registry
        self.is_disabled = False  # The "Kill Switch"
        self.stats = {
            "success": 0,
            "failure": 0,
            "retries": 0,
            "circuit_state": "closed",
            "avg_response_time": 0.0,
            "total_calls": 0,
            "total_time": 0.0,
            "last_events": [] # Store last 10 events for timeline
        }
        self.cb = None # Reference to CircuitBreaker instance

    def update_config(self, new_config: Dict[str, Any]):
        """Update the configuration at runtime."""
        if "is_disabled" in new_config:
            self.is_disabled = new_config["is_disabled"]
        
        # Don't overwrite exceptions or fallback with string representations from Redis
        safe_config = {k: v for k, v in new_config.items() if k not in ["is_disabled", "exceptions", "fallback", "metrics", "telemetry"]}
        self.config.update(safe_config)
        
        if self.cb:
            if "failure_threshold" in new_config:
                self.cb.failure_threshold = new_config["failure_threshold"]
            if "recovery_timeout" in new_config:
                self.cb.recovery_timeout = new_config["recovery_timeout"]

    def record_call(self, duration: float, success: bool):
        """Record a call and update metrics."""
        self.stats["total_calls"] += 1
        self.stats["total_time"] += duration
        self.stats["avg_response_time"] = self.stats["total_time"] / self.stats["total_calls"]
        if success:
            self.stats["success"] += 1
        else:
            self.stats["failure"] += 1
            
        if self.registry:
            self.registry.sync_stats(self.name, self.stats)
            
    def add_event(self, event_type: str, details: str = ""):
        """Add an event to the timeline."""
        event = {
            "timestamp": time.time(),
            "type": event_type,
            "details": details
        }
        self.stats["last_events"].append(event)
        if len(self.stats["last_events"]) > 10:
            self.stats["last_events"].pop(0)

        if self.registry:
            self.registry.sync_event(self.name, event)

class ServiceRegistry:
    _instance = None
    _lock = threading.Lock()

    def __new__(cls):
        with cls._lock:
            if cls._instance is None:
                cls._instance = super(ServiceRegistry, cls).__new__(cls)
                cls._instance.services = {}
                cls._instance.redis = None
                cls._instance.state_provider = InMemoryStateProvider()
        return cls._instance

    def setup_redis(self, redis_url: str):
        """Configure Redis for shared state and metrics sync."""
        with self._lock:
            if not self.redis:
                import redis
                self.redis = redis.Redis.from_url(redis_url, decode_responses=True)
                self.state_provider = RedisStateProvider(redis_url)

    def sync_stats(self, name: str, stats: dict):
        if self.redis:
            try:
                self.redis.hset(f"resilientx:stats:{name}", mapping={
                    "success": stats["success"],
                    "failure": stats["failure"],
                    "retries": stats["retries"],
                    "circuit_state": stats["circuit_state"],
                    "avg_response_time": stats["avg_response_time"]
                })
            except Exception:
                pass

    def sync_event(self, name: str, event: dict):
        if self.redis:
            try:
                event_str = json.dumps(event)
                # Store in a bounded list
                self.redis.rpush(f"resilientx:events:{name}", event_str)
                self.redis.ltrim(f"resilientx:events:{name}", -10, -1)
                
                # Publish to a channel for real-time dashboard updates
                self.redis.publish("resilientx:events", json.dumps({
                    "service": name,
                    "event": event
                }))
            except Exception:
                pass

    def get_or_create_service(self, name: str, initial_config: Dict[str, Any]) -> ServiceEntry:
        """Retrieve or create a service entry."""
        with self._lock:
            if name not in self.services:
                self.services[name] = ServiceEntry(name, initial_config, registry=self)
                if self.redis:
                    # Sync config to Redis on creation
                    try:
                        self.redis.set(f"resilientx:config:{name}", json.dumps(
                            {k: (v.__name__ if isinstance(v, type) else (list([x.__name__ for x in v]) if isinstance(v, (list, tuple)) else str(v) if k == 'fallback' else v)) for k,v in initial_config.items()}
                        ))
                    except Exception:
                        pass
            else:
                # Runtime check: fetch updated config from Redis if configured
                if self.redis:
                    try:
                        cfg_str = self.redis.get(f"resilientx:config:{name}")
                        if cfg_str:
                            parsed_cfg = json.loads(cfg_str)
                            self.services[name].update_config(parsed_cfg)
                    except Exception:
                        pass
            return self.services[name]

    def get_service(self, name: str) -> Optional[ServiceEntry]:
        """Retrieve a service entry."""
        with self._lock:
            return self.services.get(name)

    def get_all_services(self) -> List[ServiceEntry]:
        """Retrieve all services."""
        with self._lock:
            return list(self.services.values())

# Global registry instance
global_registry = ServiceRegistry()
