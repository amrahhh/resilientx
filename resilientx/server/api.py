import os
import logging
from fastapi import FastAPI, HTTPException, Request, WebSocket, WebSocketDisconnect
from fastapi.staticfiles import StaticFiles
from fastapi.responses import JSONResponse, FileResponse
from pydantic import BaseModel
from typing import Dict, Any, List, Optional, Set
import asyncio
import json
import redis.asyncio as aioredis

logger = logging.getLogger("resilientx.server")

app = FastAPI(title="ResilientX SaaS Control Plane")

# Get the directory of the current file
current_dir = os.path.dirname(os.path.abspath(__file__))
# New structure: resilientx/server/dashboard/static/
static_dir = os.path.join(current_dir, "dashboard", "static")

# Serve static files
if os.path.exists(static_dir):
    app.mount("/static", StaticFiles(directory=static_dir), name="static")

class ConfigUpdate(BaseModel):
    retries: Optional[int] = None
    backoff: Optional[float] = None
    failure_threshold: Optional[int] = None
    recovery_timeout: Optional[float] = None
    is_disabled: Optional[bool] = None

# WebSocket Manager
class ConnectionManager:
    def __init__(self):
        self.active_connections: Set[WebSocket] = set()

    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        self.active_connections.add(websocket)

    def disconnect(self, websocket: WebSocket):
        self.active_connections.remove(websocket)

    async def broadcast(self, message: dict):
        if not self.active_connections:
            return
        
        # Create a list of tasks for broadcasting
        tasks = []
        for connection in self.active_connections:
            tasks.append(connection.send_json(message))
        
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

manager = ConnectionManager()
redis_client = None

@app.on_event("startup")
async def startup_event():
    global redis_client
    redis_url = os.getenv("RESILIENTX_REDIS_URL", "redis://localhost:6379/0")
    redis_client = aioredis.from_url(redis_url, decode_responses=True)
    asyncio.create_task(redis_listener())

async def redis_listener():
    pubsub = redis_client.pubsub()
    await pubsub.subscribe("resilientx:events")
    async for message in pubsub.listen():
        if message["type"] == "message":
            try:
                data = json.loads(message["data"])
                await manager.broadcast({
                    "type": "event",
                    "service": data["service"],
                    "event": data["event"]["type"],
                    "details": data["event"]["details"]
                })
            except Exception as e:
                logger.error(f"Error processing redis event: {e}")

def _serialize_config(config: Dict[str, Any]) -> Dict[str, Any]:
    """Helper to make config JSON serializable."""
    serializable = {}
    for k, v in config.items():
        if k == "exceptions":
            serializable[k] = [getattr(ex, "__name__", str(ex)) for ex in v] if isinstance(v, (list, tuple)) else str(v)
        elif isinstance(v, (int, float, str, bool, type(None))):
            serializable[k] = v
        else:
            serializable[k] = str(v)
    return serializable

@app.middleware("http")
async def log_errors(request: Request, call_next):
    try:
        return await call_next(request)
    except Exception as e:
        logger.exception(f"Unhandled error in dashboard: {e}")
        return JSONResponse(status_code=500, content={"detail": str(e)})

@app.get("/")
async def read_index():
    index_path = os.path.join(static_dir, "index.html")
    if os.path.exists(index_path):
        return FileResponse(index_path)
    return {"message": "ResilientX Control Plane API. Frontend not found."}

@app.get("/api/stats")
async def get_stats():
    """Returns stats from Redis for all registered services."""
    if not redis_client:
        return JSONResponse(content=[])
        
    keys = await redis_client.keys("resilientx:stats:*")
    services = []
    for key in keys:
        name = key.split(":")[-1]
        raw_stats = await redis_client.hgetall(key)
        
        # Parse stats back to native types
        stats = {
            "success": int(raw_stats.get("success", 0)),
            "failure": int(raw_stats.get("failure", 0)),
            "retries": int(raw_stats.get("retries", 0)),
            "avg_response_time": float(raw_stats.get("avg_response_time", 0.0)),
            "circuit_state": raw_stats.get("circuit_state", "closed")
        }
        
        # Override state if external provider state exists
        actual_state = await redis_client.get(f"resilientx:cb:{name}:state")
        if actual_state is not None:
            stats["circuit_state"] = actual_state
            
        # Get events
        raw_events = await redis_client.lrange(f"resilientx:events:{name}", 0, -1)
        stats["last_events"] = [json.loads(e) for e in raw_events] if raw_events else []
        
        # Get config
        cfg_str = await redis_client.get(f"resilientx:config:{name}")
        config = json.loads(cfg_str) if cfg_str else {}
        is_disabled = config.pop("is_disabled", False)
        
        services.append({
            "name": name,
            "is_disabled": is_disabled,
            "stats": stats,
            "config": _serialize_config(config)
        })
        
    return JSONResponse(content=services)

@app.get("/api/dependencies")
async def get_dependencies():
    """Returns a graph of services and their dependencies."""
    if not redis_client:
        return JSONResponse(content={"nodes": [], "edges": []})
        
    keys = await redis_client.keys("resilientx:config:*")
    nodes = []
    edges = []
    
    # We use a set to keep track of added nodes to ensure uniqueness
    added_nodes = set()
    
    for key in keys:
        name = key.split(":")[-1]
        if name not in added_nodes:
            nodes.append({"id": name, "label": name})
            added_nodes.add(name)
            
        cfg_str = await redis_client.get(key)
        if cfg_str:
            config = json.loads(cfg_str)
            deps = config.get("dependencies") or []
            for dep in deps:
                if dep not in added_nodes:
                    nodes.append({"id": dep, "label": dep})
                    added_nodes.add(dep)
                edges.append({"source": name, "target": dep})
                
    return JSONResponse(content={"nodes": nodes, "edges": edges})

@app.post("/api/config/{service_name}")
async def update_config(service_name: str, config_update: ConfigUpdate):
    """Updates the configuration/state for a service in Redis."""
    if not redis_client:
        raise HTTPException(status_code=500, detail="Redis not configured")
        
    cfg_str = await redis_client.get(f"resilientx:config:{service_name}")
    if not cfg_str:
        raise HTTPException(status_code=404, detail="Service not found")
        
    current_config = json.loads(cfg_str)
    
    data = config_update.model_dump() if hasattr(config_update, "model_dump") else config_update.dict()
    new_params = {k: v for k, v in data.items() if v is not None}
    
    current_config.update(new_params)
    await redis_client.set(f"resilientx:config:{service_name}", json.dumps(current_config))
    
    # Broadcast the config update to websocket clients
    is_disabled = current_config.get("is_disabled", False)
    
    await manager.broadcast({
        "type": "config_updated",
        "service": service_name,
        "config": _serialize_config({k:v for k,v in current_config.items() if k != "is_disabled"}),
        "is_disabled": is_disabled
    })
    
    return {"message": "Config updated", "is_disabled": is_disabled}

@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await manager.connect(websocket)
    try:
        while True:
            # Just keep the connection alive
            await websocket.receive_text()
    except WebSocketDisconnect:
        manager.disconnect(websocket)

async def broadcast_event(event_type: str, service_name: str, details: str = ""):
    """Broadcasts an ad-hoc event through WebSockets directly (optional fallback if not using redis)."""
    await manager.broadcast({
        "type": "event",
        "event": event_type,
        "service": service_name,
        "details": details,
        "stats": {}  # We don't have stats in memory here
    })

def start_dashboard(host="127.0.0.1", port=8000):
    """Helper to start the dashboard."""
    import uvicorn
    uvicorn.run(app, host=host, port=port)
