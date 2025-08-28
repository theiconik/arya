#!/usr/bin/env python3
"""
Demonstration client for the Arya pub-sub system.
Shows WebSocket and REST API usage with colored output.
"""

import asyncio
import json
import time
from typing import Dict, Any
import websockets
import requests
from datetime import datetime


class Colors:
    """ANSI color codes for terminal output."""
    HEADER = '\033[95m'
    OKBLUE = '\033[94m'
    OKCYAN = '\033[96m'
    OKGREEN = '\033[92m'
    WARNING = '\033[93m'
    FAIL = '\033[91m'
    ENDC = '\033[0m'
    BOLD = '\033[1m'


class AryaTestClient:
    """Test client for demonstrating Arya pub-sub functionality."""
    
    def __init__(self, base_url: str = "http://localhost:8000"):
        self.base_url = base_url
        self.ws_url = base_url.replace("http", "ws") + "/ws"
        
    def print_colored(self, message: str, color: str = Colors.OKBLUE):
        """Print colored message with timestamp."""
        timestamp = datetime.now().strftime("%H:%M:%S")
        print(f"{color}[{timestamp}] {message}{Colors.ENDC}")
    
    def print_success(self, message: str):
        """Print success message."""
        self.print_colored(f"✅ {message}", Colors.OKGREEN)
    
    def print_error(self, message: str):
        """Print error message."""
        self.print_colored(f"❌ {message}", Colors.FAIL)
    
    def print_info(self, message: str):
        """Print info message."""
        self.print_colored(f"ℹ️  {message}", Colors.OKCYAN)
    
    def print_warning(self, message: str):
        """Print warning message."""
        self.print_colored(f"⚠️  {message}", Colors.WARNING)
    
    def test_rest_api(self):
        """Test REST API endpoints."""
        self.print_colored(f"\n{Colors.BOLD}🌐 Testing REST API Endpoints{Colors.ENDC}")
        
        try:
            # Test health endpoint
            self.print_info("Testing health endpoint...")
            response = requests.get(f"{self.base_url}/health")
            if response.status_code == 200:
                data = response.json()
                self.print_success(f"Health check: {data['topics']} topics, {data['subscribers']} subscribers, uptime: {data['uptime_sec']}s")
            else:
                self.print_error(f"Health check failed: {response.status_code}")
            
            # Test topic creation
            self.print_info("Creating test topics...")
            topics_to_create = ["orders", "notifications", "analytics"]
            
            for topic in topics_to_create:
                response = requests.post(f"{self.base_url}/topics", json={"name": topic})
                if response.status_code == 201:
                    self.print_success(f"Created topic: {topic}")
                elif response.status_code == 409:
                    self.print_warning(f"Topic already exists: {topic}")
                else:
                    self.print_error(f"Failed to create topic {topic}: {response.status_code}")
            
            # Test listing topics
            self.print_info("Listing topics...")
            response = requests.get(f"{self.base_url}/topics")
            if response.status_code == 200:
                data = response.json()
                self.print_success(f"Found {len(data['topics'])} topics:")
                for topic in data['topics']:
                    print(f"  📁 {topic['name']}: {topic['subscribers']} subscribers, {topic['messages']} messages")
            
            # Test stats endpoint
            self.print_info("Getting system statistics...")
            response = requests.get(f"{self.base_url}/stats")
            if response.status_code == 200:
                data = response.json()
                self.print_success(f"System stats retrieved for {len(data['topics'])} topics")
            
        except requests.exceptions.ConnectionError:
            self.print_error("Could not connect to Arya server. Make sure it's running on localhost:8000")
            return False
        except Exception as e:
            self.print_error(f"REST API test failed: {e}")
            return False
        
        return True
    
    async def websocket_subscriber(self, client_id: str, topic: str, duration: int = 10):
        """WebSocket subscriber that listens for messages."""
        try:
            async with websockets.connect(self.ws_url) as websocket:
                self.print_info(f"Subscriber {client_id} connected")
                
                # Receive welcome message
                welcome = await websocket.recv()
                welcome_data = json.loads(welcome)
                if welcome_data["type"] == "info":
                    self.print_success(f"Subscriber {client_id} received welcome")
                
                # Subscribe to topic
                subscribe_msg = {
                    "type": "subscribe",
                    "topic": topic,
                    "client_id": client_id,
                    "last_n": 3,  # Get last 3 messages
                    "request_id": f"sub-{client_id}"
                }
                await websocket.send(json.dumps(subscribe_msg))
                
                # Listen for messages
                start_time = time.time()
                message_count = 0
                
                while time.time() - start_time < duration:
                    try:
                        message = await asyncio.wait_for(websocket.recv(), timeout=1.0)
                        data = json.loads(message)
                        
                        if data["type"] == "ack":
                            self.print_success(f"Subscriber {client_id} subscribed to {topic}")
                        elif data["type"] == "event":
                            message_count += 1
                            payload = data["message"]["payload"]
                            self.print_colored(f"📨 {client_id} received: {payload}", Colors.OKCYAN)
                        elif data["type"] == "error":
                            self.print_error(f"Subscriber {client_id} error: {data['error']['message']}")
                        
                    except asyncio.TimeoutError:
                        continue  # No message received, continue listening
                
                self.print_info(f"Subscriber {client_id} received {message_count} messages")
                
        except Exception as e:
            self.print_error(f"Subscriber {client_id} error: {e}")
    
    async def websocket_publisher(self, client_id: str, topic: str, message_count: int = 5):
        """WebSocket publisher that sends messages."""
        try:
            async with websockets.connect(self.ws_url) as websocket:
                self.print_info(f"Publisher {client_id} connected")
                
                # Receive welcome message
                welcome = await websocket.recv()
                
                # Publish messages
                for i in range(message_count):
                    message_data = {
                        "id": i + 1,
                        "timestamp": datetime.now().isoformat(),
                        "data": f"Test message {i + 1} from {client_id}",
                        "value": (i + 1) * 10
                    }
                    
                    publish_msg = {
                        "type": "publish",
                        "topic": topic,
                        "message": message_data,
                        "request_id": f"pub-{client_id}-{i}"
                    }
                    
                    await websocket.send(json.dumps(publish_msg))
                    
                    # Wait for acknowledgment
                    ack = await websocket.recv()
                    ack_data = json.loads(ack)
                    
                    if ack_data["type"] == "ack":
                        self.print_success(f"Publisher {client_id} sent message {i + 1}")
                    else:
                        self.print_error(f"Publisher {client_id} failed to send message {i + 1}")
                    
                    await asyncio.sleep(0.5)  # Small delay between messages
                
                self.print_info(f"Publisher {client_id} finished sending {message_count} messages")
                
        except Exception as e:
            self.print_error(f"Publisher {client_id} error: {e}")
    
    async def test_websocket_pubsub(self):
        """Test WebSocket pub-sub functionality."""
        self.print_colored(f"\n{Colors.BOLD}🔌 Testing WebSocket Pub-Sub{Colors.ENDC}")
        
        topic = "orders"
        
        # Start multiple subscribers
        subscriber_tasks = [
            self.websocket_subscriber("subscriber-1", topic, 15),
            self.websocket_subscriber("subscriber-2", topic, 15),
            self.websocket_subscriber("subscriber-3", topic, 15)
        ]
        
        # Start publisher after a short delay
        async def delayed_publisher():
            await asyncio.sleep(2)  # Let subscribers connect first
            await self.websocket_publisher("publisher-1", topic, 8)
        
        publisher_task = delayed_publisher()
        
        # Run all tasks concurrently
        await asyncio.gather(*subscriber_tasks, publisher_task, return_exceptions=True)
    
    async def test_error_scenarios(self):
        """Test error handling scenarios."""
        self.print_colored(f"\n{Colors.BOLD}⚠️  Testing Error Scenarios{Colors.ENDC}")
        
        try:
            async with websockets.connect(self.ws_url) as websocket:
                # Receive welcome message
                await websocket.recv()
                
                # Test subscribing to non-existent topic
                self.print_info("Testing subscription to non-existent topic...")
                subscribe_msg = {
                    "type": "subscribe",
                    "topic": "nonexistent-topic",
                    "client_id": "error-test-client"
                }
                await websocket.send(json.dumps(subscribe_msg))
                
                response = await websocket.recv()
                data = json.loads(response)
                
                if data["type"] == "error" and data["error"]["code"] == "TOPIC_NOT_FOUND":
                    self.print_success("✅ Correctly handled non-existent topic error")
                else:
                    self.print_error("❌ Did not handle non-existent topic error correctly")
                
                # Test invalid JSON
                self.print_info("Testing invalid JSON handling...")
                await websocket.send("invalid json")
                
                response = await websocket.recv()
                data = json.loads(response)
                
                if data["type"] == "error" and data["error"]["code"] == "BAD_REQUEST":
                    self.print_success("✅ Correctly handled invalid JSON error")
                else:
                    self.print_error("❌ Did not handle invalid JSON error correctly")
                
                # Test ping-pong
                self.print_info("Testing ping-pong...")
                ping_msg = {"type": "ping", "request_id": "test-ping"}
                await websocket.send(json.dumps(ping_msg))
                
                response = await websocket.recv()
                data = json.loads(response)
                
                if data["type"] == "pong" and data["request_id"] == "test-ping":
                    self.print_success("✅ Ping-pong working correctly")
                else:
                    self.print_error("❌ Ping-pong not working correctly")
        
        except Exception as e:
            self.print_error(f"Error scenario test failed: {e}")
    
    async def performance_test(self):
        """Basic performance test."""
        self.print_colored(f"\n{Colors.BOLD}🚀 Performance Test{Colors.ENDC}")
        
        topic = "performance-test"
        
        # Create topic via REST API
        requests.post(f"{self.base_url}/topics", json={"name": topic})
        
        # Test with multiple concurrent publishers and subscribers
        start_time = time.time()
        
        tasks = []
        
        # Add subscribers
        for i in range(5):
            tasks.append(self.websocket_subscriber(f"perf-sub-{i}", topic, 8))
        
        # Add publishers
        for i in range(3):
            async def delayed_pub(pub_id):
                await asyncio.sleep(1)
                await self.websocket_publisher(f"perf-pub-{pub_id}", topic, 10)
            
            tasks.append(delayed_pub(i))
        
        # Run all tasks
        await asyncio.gather(*tasks, return_exceptions=True)
        
        end_time = time.time()
        duration = end_time - start_time
        
        self.print_success(f"Performance test completed in {duration:.2f} seconds")
        
        # Get final stats
        response = requests.get(f"{self.base_url}/stats")
        if response.status_code == 200:
            data = response.json()
            if topic in data["topics"]:
                stats = data["topics"][topic]
                self.print_info(f"Final stats - Messages: {stats['messages']}, Subscribers: {stats['subscribers']}")
    
    async def run_all_tests(self):
        """Run all test scenarios."""
        self.print_colored(f"\n{Colors.BOLD}🎯 Arya Pub-Sub System Test Client{Colors.ENDC}")
        self.print_colored("=" * 50)
        
        # Test REST API first
        if not self.test_rest_api():
            self.print_error("REST API tests failed. Exiting.")
            return
        
        # Test WebSocket functionality
        await self.test_websocket_pubsub()
        
        # Test error scenarios
        await self.test_error_scenarios()
        
        # Performance test
        await self.performance_test()
        
        self.print_colored(f"\n{Colors.BOLD}🎉 All tests completed!{Colors.ENDC}")
        
        # Final system stats
        self.print_info("Final system statistics:")
        response = requests.get(f"{self.base_url}/health")
        if response.status_code == 200:
            data = response.json()
            print(f"  📊 Topics: {data['topics']}")
            print(f"  👥 Subscribers: {data['subscribers']}")
            print(f"  ⏱️  Uptime: {data['uptime_sec']} seconds")


async def main():
    """Main function to run the test client."""
    client = AryaTestClient()
    await client.run_all_tests()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print(f"\n{Colors.WARNING}Test interrupted by user{Colors.ENDC}")
    except Exception as e:
        print(f"\n{Colors.FAIL}Test failed with error: {e}{Colors.ENDC}")