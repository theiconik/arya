# Cursor AI Assistant Guide: In-Memory Pub/Sub System
**🎯 INTERVIEW ASSIGNMENT - 120 MINUTES FOCUSED APPROACH**

## Project Overview
Build a WebSocket-based pub/sub system with REST APIs using Python FastAPI in **exactly 2 hours**.

**Priority Order (MVP First):**
1. ✅ **Core pub/sub functionality** (WebSocket + REST)
2. ✅ **Thread safety** (basic concurrency)
3. ✅ **Essential unit tests** (core logic only)
4. ✅ **Docker setup** (must run in container)
5. ⚡ **Stretch features** (if time permits)

## Pre-Setup Checklist
- [✅] Create new directory: `mkdir pubsub-system && cd pubsub-system`
- [✅] Initialize git: `git init`
- [✅] Open in Cursor: `cursor .`
- [✅] Have the assignment PDF open for reference

---

## Phase 1: Project Structure & Basic Setup (15 minutes)

### Task 1.1: Create Project Structure
**Prompt for Cursor:**
```
Setup testing infrastructure:

1. Create pytest.ini configuration:
   - Set asyncio_mode = auto
   - Configure test discovery patterns
   - Set log levels for testing

2. Create .github/workflows/test.yml for CI (optional):
   - Run tests on Python 3.11
   - Include Docker build test
   - Run pytest with coverage reporting

3. Update requirements-dev.txt with additional dev dependencies:
   - coverage>=7.0.0
   - black>=23.0.0 (code formatting)
   - flake8>=6.0.0 (linting)

4. Add test commands to README:
   - pytest tests/ -v
   - pytest tests/ --cov=. --cov-report=html
```

## Phase 8: Final Polish & Documentation (10 minutes)
```
Create a FastAPI project structure for an in-memory pub/sub system with:
- main.py (FastAPI app entry point)
- models.py (data models for messages, topics, etc.)
- pubsub.py (core pub/sub logic with in-memory storage)
- websocket_handler.py (WebSocket connection management)
- requirements.txt (FastAPI, uvicorn, python-multipart, websockets)
- Dockerfile (production-ready Python container)
- README.md (basic setup instructions)
- .gitignore (Python specific)

Include type hints and async/await patterns throughout.
```

### Task 1.2: Setup Dependencies
**Prompt for Cursor:**
```
Create requirements.txt with these exact dependencies:
- fastapi>=0.104.0
- uvicorn[standard]>=0.24.0
- websockets>=12.0
- python-multipart>=0.0.6
- pydantic>=2.0.0
- pytest>=7.4.0
- pytest-asyncio>=0.21.0
- httpx>=0.25.0 (for FastAPI testing)
- requests>=2.31.0 (for test client)

Also create a Dockerfile that:
- Uses python:3.11-slim base image
- Installs requirements
- Exposes port 8000
- Runs with uvicorn main:app --host 0.0.0.0 --port 8000
```

---

## Phase 2: Core Data Models & In-Memory Storage (20 minutes)

### Task 2.1: Define Message & Topic Models
**Prompt for Cursor:**
```
In models.py, create Pydantic models for:

1. Message model with:
   - id: UUID
   - payload: Any (JSON serializable)
   - timestamp: datetime

2. WebSocket request models for:
   - SubscribeRequest (type, topic, client_id, last_n?, request_id?)
   - UnsubscribeRequest (type, topic, client_id, request_id?)
   - PublishRequest (type, topic, message, request_id?)
   - PingRequest (type, request_id?)

3. WebSocket response models for:
   - AckResponse, EventResponse, ErrorResponse, PongResponse, InfoResponse

4. HTTP models for:
   - TopicCreateRequest, TopicResponse, HealthResponse, StatsResponse

Use proper type hints and validation.
```

### Task 2.2: In-Memory Pub/Sub Core
**Prompt for Cursor:**
```
In pubsub.py, create a PubSubManager class that handles:

1. Thread-safe in-memory storage using asyncio locks:
   - topics: Dict[str, Topic] (where Topic has name, message history)
   - subscribers: Dict[str, Dict[str, WebSocket]] (topic -> client_id -> websocket)
   - message_history: Dict[str, List[Message]] (topic -> messages, max 100 per topic)

2. Core methods:
   - async create_topic(name: str)
   - async delete_topic(name: str) 
   - async subscribe(topic: str, client_id: str, websocket: WebSocket, last_n: int = 0)
   - async unsubscribe(topic: str, client_id: str)
   - async publish(topic: str, message: Message)
   - async get_topics() -> List[TopicInfo]
   - async get_stats() -> Dict

3. Include proper error handling for topic not found, duplicate subscriptions, etc.
4. Implement last_n message replay functionality
5. Use asyncio.Lock() for thread safety

Make it a singleton instance that can be imported.
```

---

## Phase 3: WebSocket Handler Implementation (30 minutes)

### Task 3.1: WebSocket Connection Manager
**Prompt for Cursor:**
```
In websocket_handler.py, create a WebSocketManager class that:

1. Manages individual WebSocket connections with:
   - connection_id generation (UUID)
   - heartbeat/ping handling every 30 seconds
   - graceful disconnection cleanup
   - Message parsing and validation

2. Handle incoming WebSocket messages:
   - Parse JSON and validate against request models
   - Route to appropriate handlers (subscribe/unsubscribe/publish/ping)
   - Send proper responses (ack/error/pong)
   - Handle malformed JSON with proper error responses

3. Message broadcasting:
   - Fan-out messages to all topic subscribers
   - Handle slow consumers with bounded queues (max 100 messages)
   - On queue overflow: disconnect with SLOW_CONSUMER error

4. Proper error codes: BAD_REQUEST, TOPIC_NOT_FOUND, SLOW_CONSUMER, INTERNAL

Include comprehensive error handling and logging.
```

### Task 3.2: WebSocket Endpoint
**Prompt for Cursor:**
```
Add to main.py a WebSocket endpoint at /ws that:

1. Accepts WebSocket connections
2. Creates a WebSocketManager instance for each connection
3. Handles connection lifecycle (connect/disconnect)
4. Processes incoming messages in a loop
5. Implements proper error handling and cleanup
6. Logs connection events

Use the WebSocketManager and PubSubManager classes.
Include proper exception handling for WebSocket disconnections.
```

---

## Phase 4: REST API Endpoints (25 minutes)

### Task 4.1: Topic Management APIs
**Prompt for Cursor:**
```
In main.py, implement these REST endpoints:

1. POST /topics
   - Accept JSON: {"name": "topic_name"}
   - Return 201: {"status": "created", "topic": "topic_name"}
   - Return 409: {"error": "Topic already exists"} if duplicate

2. DELETE /topics/{name}
   - Return 200: {"status": "deleted", "topic": "topic_name"}
   - Return 404: {"error": "Topic not found"} if missing
   - Disconnect all subscribers to deleted topic

3. GET /topics
   - Return: {"topics": [{"name": "orders", "subscribers": 3}]}

Use the PubSubManager singleton for all operations.
Include proper HTTP status codes and error handling.
```

### Task 4.2: Health & Stats APIs
**Prompt for Cursor:**
```
Add these monitoring endpoints to main.py:

1. GET /health
   - Return: {"uptime_sec": 123, "topics": 2, "subscribers": 4}
   - Calculate uptime from app start time

2. GET /stats  
   - Return: {"topics": {"orders": {"messages": 42, "subscribers": 3}}}
   - Show per-topic message counts and subscriber counts

Track application start time as a global variable.
Use the PubSubManager to get current statistics.
```

---

## Phase 5: Concurrency & Safety (20 minutes)

### Task 5.1: Thread Safety Review
**Prompt for Cursor:**
```
Review all code and ensure thread safety by:

1. Adding asyncio.Lock() to all shared data structures in PubSubManager
2. Using async context managers (async with lock:) around critical sections
3. Ensuring WebSocket operations are properly synchronized
4. Adding proper cleanup on connection drops

Focus on race conditions in:
- Topic creation/deletion
- Subscribe/unsubscribe operations  
- Message publishing and fan-out
- Subscriber list modifications

Add comprehensive error handling for concurrent access.
```

### Task 5.2: Graceful Shutdown
**Prompt for Cursor:**
```
Implement graceful shutdown handling:

1. Add signal handlers for SIGTERM/SIGINT in main.py
2. Stop accepting new WebSocket connections
3. Send close messages to existing connections
4. Wait for in-flight messages to be delivered (best effort, max 5 seconds)
5. Clean up resources

Use asyncio.create_task() for background cleanup tasks.
```

---

## Phase 6: Docker & Documentation (20 minutes)

### Task 6.1: Docker Implementation
**Prompt for Cursor:**
```
Create a production-ready Dockerfile that:

1. Uses python:3.11-slim as base
2. Sets working directory to /app
3. Copies requirements.txt and installs dependencies
4. Copies application code
5. Creates non-root user for security
6. Exposes port 8000
7. Uses uvicorn with proper production settings:
   - uvicorn main:app --host 0.0.0.0 --port 8000 --workers 1

Also create docker-compose.yml for easy local testing with port mapping.
```

### Task 6.2: README & Documentation
**Prompt for Cursor:**
```
Create a comprehensive README.md with:

1. Project description and features
2. Quick start with Docker: docker build -t pubsub . && docker run -p 8000:8000 pubsub
3. API documentation with example curl commands for all endpoints
4. WebSocket protocol examples with sample JSON messages
5. Design decisions and assumptions:
   - Backpressure policy (disconnect slow consumers)
   - Message history limit (100 messages per topic)
   - No persistence (in-memory only)
6. Testing instructions with example WebSocket clients
7. Architecture overview

Include example curl commands and WebSocket test scripts.
```

---

## Phase 7: Unit Tests & Integration Testing (25 minutes)

### Task 7.1: Unit Tests for Core Logic
**Prompt for Cursor:**
```
Create comprehensive unit tests in tests/ directory:

1. tests/test_pubsub.py - Test PubSubManager class:
   - test_create_topic_success()
   - test_create_topic_duplicate_error()
   - test_delete_topic_success()
   - test_delete_topic_not_found()
   - test_subscribe_unsubscribe()
   - test_publish_to_subscribers()
   - test_message_history_and_replay()
   - test_concurrent_operations()
   - test_subscriber_cleanup_on_disconnect()

2. tests/test_models.py - Test Pydantic models:
   - test_message_validation()
   - test_websocket_request_models()
   - test_websocket_response_models()
   - test_invalid_data_handling()

3. tests/conftest.py - Pytest fixtures:
   - pubsub_manager fixture
   - sample_messages fixture
   - mock_websocket fixture

Use pytest, pytest-asyncio, and unittest.mock for mocking WebSocket connections.
Include both positive and negative test cases.
```

### Task 7.2: Integration Tests for APIs
**Prompt for Cursor:**
```
Create tests/test_api.py for REST endpoint testing:

1. Use FastAPI's TestClient for HTTP testing:
   - test_create_topic_endpoint()
   - test_delete_topic_endpoint()
   - test_get_topics_endpoint()
   - test_health_endpoint()
   - test_stats_endpoint()
   - test_error_responses()

2. Create tests/test_websocket.py for WebSocket testing:
   - test_websocket_connection()
   - test_subscribe_unsubscribe_flow()
   - test_publish_receive_messages()
   - test_ping_pong()
   - test_error_handling()
   - test_multiple_subscribers()
   - test_slow_consumer_handling()

Use FastAPI's WebSocketTestClient and pytest-asyncio.
Mock the PubSubManager where needed for isolated testing.
```

### Task 7.3: Load & Performance Tests
**Prompt for Cursor:**
```
Create tests/test_performance.py for basic load testing:

1. Test concurrent subscribers (simulate 50+ connections)
2. Test message throughput (1000+ messages/second)
3. Test memory usage with message history
4. Test WebSocket connection limits
5. Test graceful degradation under load

Use asyncio.create_task() to simulate concurrent operations.
Include performance benchmarks and assertions for acceptable limits.
```

### Task 7.4: End-to-End Test Client
**Prompt for Cursor:**
```
Create test_client.py as a demonstration script:

1. Real WebSocket client using websockets library
2. REST API testing using requests library
3. Multi-subscriber pub/sub demonstration
4. Error scenario testing
5. Performance timing measurements

Make it runnable with: python test_client.py
Include colored output and progress indicators for demo purposes.
```

### Task 7.5: Test Configuration & CI Setup
**Prompt for Cursor:**
```
Final review and polish:

1. Add proper logging throughout the application
2. Ensure all error messages are user-friendly
3. Add input validation for all endpoints
4. Check that all WebSocket message types are handled
5. Verify Docker build works correctly
6. Add any missing type hints

Test the complete flow: Docker build -> run -> REST calls -> WebSocket pub/sub
```

---

## Completion Checklist

Before submission, verify:
- [ ] Docker builds and runs successfully
- [ ] All REST endpoints work (POST/DELETE/GET topics, health, stats)
- [ ] WebSocket pub/sub works with multiple clients
- [ ] **Unit tests pass: `pytest tests/ -v`**
- [ ] **Integration tests demonstrate full functionality**
- [ ] **Test coverage is > 80%: `pytest --cov=. --cov-report=term`**
- [ ] Error handling works properly
- [ ] README has clear setup instructions
- [ ] Code is clean with proper type hints
- [ ] Graceful shutdown works
- [ ] Last_n message replay works
- [ ] Git repository is clean and committed

## Time Allocation Summary
- Setup & Structure: 15 min
- Models & Storage: 20 min  
- WebSocket Handler: 30 min
- REST APIs: 25 min
- Concurrency & Safety: 20 min
- **Unit Tests & Integration Testing: 25 min**
- Docker & Docs: 20 min
- **Final Polish & Documentation: 10 min**
**Total: 165 minutes (2 hours 45 minutes with comprehensive testing)**

---

## Emergency Shortcuts (if running behind)
- **Skip performance tests** (keep unit & integration tests)
- **Reduce test coverage target to 60%**
- Skip graceful shutdown implementation
- Reduce message history to 10 instead of 100
- Simplify error handling to basic try/catch
- Use basic Docker setup without security hardening
- **Minimum viable testing: Just test_pubsub.py and test_api.py**