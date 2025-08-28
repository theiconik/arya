"""
Integration tests for REST API endpoints.
"""

import pytest
from fastapi.testclient import TestClient

from arya.api.main import create_app

app = create_app()


class TestTopicEndpoints:
    """Test topic management REST endpoints."""
    
    @pytest.fixture
    def client(self):
        """FastAPI test client."""
        return TestClient(app)
    
    def test_create_topic_success(self, client):
        """Test successful topic creation."""
        response = client.post("/topics", json={"name": "orders"})
        
        assert response.status_code == 201
        data = response.json()
        assert data["status"] == "created"
        assert data["topic"] == "orders"
    
    def test_create_topic_duplicate(self, client):
        """Test creating duplicate topic returns 409."""
        # Create topic first
        client.post("/topics", json={"name": "orders"})
        
        # Try to create again
        response = client.post("/topics", json={"name": "orders"})
        
        assert response.status_code == 409
        data = response.json()
        assert "already exists" in data["error"]
    
    def test_create_topic_invalid_name(self, client):
        """Test creating topic with invalid name."""
        response = client.post("/topics", json={"name": ""})
        
        assert response.status_code == 422  # Validation error
    
    def test_delete_topic_success(self, client):
        """Test successful topic deletion."""
        # Create topic first
        client.post("/topics", json={"name": "orders"})
        
        # Delete topic
        response = client.delete("/topics/orders")
        
        assert response.status_code == 200
        data = response.json()
        assert data["status"] == "deleted"
        assert data["topic"] == "orders"
    
    def test_delete_topic_not_found(self, client):
        """Test deleting non-existent topic returns 404."""
        response = client.delete("/topics/nonexistent")
        
        assert response.status_code == 404
        data = response.json()
        assert "not found" in data["error"]
    
    def test_list_topics_empty(self, client):
        """Test listing topics when none exist."""
        response = client.get("/topics")
        
        assert response.status_code == 200
        data = response.json()
        assert data["topics"] == []
    
    def test_list_topics_with_data(self, client):
        """Test listing topics with existing data."""
        # Create some topics
        client.post("/topics", json={"name": "orders"})
        client.post("/topics", json={"name": "notifications"})
        
        response = client.get("/topics")
        
        assert response.status_code == 200
        data = response.json()
        assert len(data["topics"]) == 2
        
        topic_names = [topic["name"] for topic in data["topics"]]
        assert "orders" in topic_names
        assert "notifications" in topic_names
        
        # Check topic structure
        for topic in data["topics"]:
            assert "name" in topic
            assert "subscribers" in topic
            assert "messages" in topic
            assert isinstance(topic["subscribers"], int)
            assert isinstance(topic["messages"], int)


class TestHealthEndpoint:
    """Test health check endpoint."""
    
    @pytest.fixture
    def client(self):
        """FastAPI test client."""
        return TestClient(app)
    
    def test_health_check(self, client):
        """Test health check endpoint."""
        response = client.get("/health")
        
        assert response.status_code == 200
        data = response.json()
        
        # Check required fields
        assert "uptime_sec" in data
        assert "topics" in data
        assert "subscribers" in data
        
        # Check data types
        assert isinstance(data["uptime_sec"], int)
        assert isinstance(data["topics"], int)
        assert isinstance(data["subscribers"], int)
        
        # Uptime should be non-negative
        assert data["uptime_sec"] >= 0


class TestStatsEndpoint:
    """Test statistics endpoint."""
    
    @pytest.fixture
    def client(self):
        """FastAPI test client."""
        return TestClient(app)
    
    def test_stats_empty(self, client):
        """Test stats endpoint with no topics."""
        response = client.get("/stats")
        
        assert response.status_code == 200
        data = response.json()
        
        assert "topics" in data
        assert isinstance(data["topics"], dict)
        assert len(data["topics"]) == 0
    
    def test_stats_with_topics(self, client):
        """Test stats endpoint with existing topics."""
        # Create some topics
        client.post("/topics", json={"name": "orders"})
        client.post("/topics", json={"name": "notifications"})
        
        response = client.get("/stats")
        
        assert response.status_code == 200
        data = response.json()
        
        assert "topics" in data
        assert len(data["topics"]) == 2
        
        # Check topic stats structure
        for topic_name, stats in data["topics"].items():
            assert topic_name in ["orders", "notifications"]
            assert "messages" in stats
            assert "subscribers" in stats
            assert isinstance(stats["messages"], int)
            assert isinstance(stats["subscribers"], int)


class TestRootEndpoint:
    """Test root endpoint."""
    
    @pytest.fixture
    def client(self):
        """FastAPI test client."""
        return TestClient(app)
    
    def test_root_endpoint(self, client):
        """Test root endpoint returns system information."""
        response = client.get("/")
        
        assert response.status_code == 200
        data = response.json()
        
        # Check required fields
        assert "service" in data
        assert "version" in data
        assert "status" in data
        assert "uptime_sec" in data
        assert "topics" in data
        assert "subscribers" in data
        assert "endpoints" in data
        
        # Check values
        assert data["service"] == "Arya Pub-Sub System"
        assert data["version"] == "1.0.0"
        assert data["status"] == "running"
        
        # Check endpoints info
        endpoints = data["endpoints"]
        assert "websocket" in endpoints
        assert "health" in endpoints
        assert "stats" in endpoints
        assert "topics" in endpoints


class TestErrorHandling:
    """Test API error handling."""
    
    @pytest.fixture
    def client(self):
        """FastAPI test client."""
        return TestClient(app)
    
    def test_invalid_json_request(self, client):
        """Test handling of invalid JSON in request body."""
        response = client.post(
            "/topics",
            data="invalid json",
            headers={"Content-Type": "application/json"}
        )
        
        assert response.status_code == 422
    
    def test_missing_required_fields(self, client):
        """Test handling of missing required fields."""
        response = client.post("/topics", json={})
        
        assert response.status_code == 422
    
    def test_invalid_topic_name_format(self, client):
        """Test validation of topic name format."""
        # Empty name
        response = client.post("/topics", json={"name": ""})
        assert response.status_code == 422
        
        # Whitespace only
        response = client.post("/topics", json={"name": "   "})
        assert response.status_code == 422
        
        # Too long name
        long_name = "a" * 101
        response = client.post("/topics", json={"name": long_name})
        assert response.status_code == 422
    
    def test_method_not_allowed(self, client):
        """Test method not allowed responses."""
        # Try PUT on topics endpoint (not supported)
        response = client.put("/topics", json={"name": "test"})
        assert response.status_code == 405
    
    def test_not_found_endpoint(self, client):
        """Test 404 for non-existent endpoints."""
        response = client.get("/nonexistent")
        assert response.status_code == 404


class TestConcurrentRequests:
    """Test API behavior under concurrent requests."""
    
    @pytest.fixture
    def client(self):
        """FastAPI test client."""
        return TestClient(app)
    
    def test_concurrent_topic_creation(self, client):
        """Test concurrent topic creation requests."""
        import threading
        import time
        
        results = []
        
        def create_topic(name):
            response = client.post("/topics", json={"name": name})
            results.append((name, response.status_code))
        
        # Create multiple topics concurrently
        threads = []
        for i in range(5):
            thread = threading.Thread(target=create_topic, args=(f"topic-{i}",))
            threads.append(thread)
            thread.start()
        
        # Wait for all threads to complete
        for thread in threads:
            thread.join()
        
        # Check results
        assert len(results) == 5
        for name, status_code in results:
            assert status_code == 201  # All should succeed with unique names
    
    def test_concurrent_same_topic_creation(self, client):
        """Test concurrent creation of the same topic."""
        import threading
        
        results = []
        
        def create_same_topic():
            response = client.post("/topics", json={"name": "concurrent-test"})
            results.append(response.status_code)
        
        # Try to create the same topic concurrently
        threads = []
        for _ in range(3):
            thread = threading.Thread(target=create_same_topic)
            threads.append(thread)
            thread.start()
        
        # Wait for all threads to complete
        for thread in threads:
            thread.join()
        
        # Check results - one should succeed (201), others should fail (409)
        assert len(results) == 3
        success_count = sum(1 for code in results if code == 201)
        conflict_count = sum(1 for code in results if code == 409)
        
        assert success_count == 1
        assert conflict_count == 2