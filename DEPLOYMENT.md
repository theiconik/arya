# Deploying Arya Pub-Sub System on Render

This guide provides step-by-step instructions for deploying the Arya pub-sub system on [Render](https://render.com), a modern cloud platform that makes deployment simple and scalable.

## 🚀 Quick Deployment

### Prerequisites

1. **GitHub Repository**: Your code should be in a GitHub repository
2. **Render Account**: Sign up at [render.com](https://render.com)
3. **Required Files**: Ensure these files are in your repository:
   - `render.yaml` (deployment configuration)
   - `start.sh` (startup script)
   - `requirements.txt` (Python dependencies)

### Option 1: Deploy with Blueprint (Recommended)

1. **Connect Repository**:
   - Log into your Render dashboard
   - Click "New" → "Blueprint"
   - Connect your GitHub repository
   - Render will automatically detect the `render.yaml` file

2. **Review Configuration**:
   - Service name: `arya-pubsub`
   - Plan: Starter (free tier available)
   - Region: Oregon (configurable)
   - Environment: Production

3. **Deploy**:
   - Click "Apply" to deploy
   - Render will build and deploy automatically
   - Monitor logs during deployment

### Option 2: Manual Web Service Setup

1. **Create Web Service**:
   - Go to Render dashboard
   - Click "New" → "Web Service"
   - Connect your GitHub repository

2. **Configure Service**:
   ```
   Name: arya-pubsub
   Environment: Python 3
   Build Command: pip install -r requirements.txt
   Start Command: bash start.sh
   ```

3. **Set Environment Variables** (see section below)

4. **Deploy**: Click "Create Web Service"

## 🔧 Configuration Details

### Environment Variables

The following environment variables are automatically configured in `render.yaml`:

```yaml
# Core Configuration
ARYA_ENV=production
ARYA_HOST=0.0.0.0
ARYA_PORT=10000          # Render uses port 10000
ARYA_RELOAD=false

# Performance Settings
ARYA_MAX_CONNECTIONS=500  # Adjusted for Render limits
ARYA_WS_QUEUE_SIZE=100
ARYA_MESSAGE_BATCHING=true

# Security Settings
ARYA_ENABLE_CORS=true
ARYA_CORS_ORIGINS=*      # Configure for your domain

# Python Configuration
PYTHONPATH=/opt/render/project/src
```

### Custom Domain Configuration

If you want to use a custom domain:

1. In Render dashboard, go to your service settings
2. Navigate to "Custom Domains"
3. Add your domain
4. Update DNS records as instructed
5. Update `ARYA_CORS_ORIGINS` to include your domain

## 📡 Service URLs

After deployment, your service will be available at:

- **Public URL**: `https://arya-6hvo.onrender.com`
- **WebSocket**: `wss://arya-6hvo.onrender.com/ws`
- **Health Check**: `https://arya-6hvo.onrender.com/health`
- **API Docs**: `https://arya-6hvo.onrender.com/docs` (disabled in production)

## ✅ **Deployment Status: SUCCESSFUL**

Your Arya pub-sub system is now live and running! The service shows:
- Status: Running
- Uptime: Active
- Topics: 0 (ready for new topics)
- Subscribers: 0 (ready for connections)
- Configuration: All settings properly loaded

## 🧪 Testing Your Deployment

### 1. Health Check

```bash
curl https://arya-6hvo.onrender.com/health
```

Expected response:
```json
{
  "uptime_sec": 123,
  "topics": 0,
  "subscribers": 0
}
```

**✅ VERIFIED**: Your deployment is working! The service is responding correctly.

**Current Service Configuration** (from [https://arya-6hvo.onrender.com](https://arya-6hvo.onrender.com)):
```json
{
  "service": "Arya Pub-Sub System",
  "version": "1.0.0", 
  "status": "running",
  "endpoints": {
    "websocket": "/ws",
    "health": "/health", 
    "stats": "/stats",
    "topics": "/topics"
  },
  "configuration": {
    "max_topics": 1000,
    "ws_queue_size": 100,
    "heartbeat_interval": 30,
    "message_batching": true
  }
}
```

### 2. Create a Topic

```bash
curl -X POST "https://arya-6hvo.onrender.com/topics" \
     -H "Content-Type: application/json" \
     -d '{"name": "test-topic"}'
```

### 3. WebSocket Connection Test

Use the provided `test_client.py` script, updating the URL:

```python
# In test_client.py, update the URL
ws_url = "wss://arya-6hvo.onrender.com/ws"
api_base = "https://arya-6hvo.onrender.com"
```

Then run:
```bash
python test_client.py
```

## 🔍 Monitoring and Logs

### Viewing Logs

1. Go to your service in Render dashboard
2. Click on "Logs" tab
3. Monitor real-time application logs
4. Use filters to search for specific events

### Key Metrics to Monitor

- **Response Time**: Available in Render dashboard
- **Memory Usage**: Monitor for memory leaks
- **Connection Count**: Check `/health` endpoint
- **Error Rates**: Monitor logs for errors

### Health Monitoring

Set up monitoring alerts:

1. Use Render's built-in health checks (configured to `/health`)
2. Set up external monitoring (UptimeRobot, etc.)
3. Monitor WebSocket connection stability

## ⚙️ Performance Optimization

### Render Plan Recommendations

- **Starter Plan**: Good for development/testing (512MB RAM, shared CPU)
- **Standard Plan**: Recommended for production (1GB RAM, dedicated CPU)
- **Pro Plan**: For high-traffic applications (2GB+ RAM, multiple CPU)

### Scaling Considerations

1. **Vertical Scaling**: Upgrade to higher plans for more resources
2. **Connection Limits**: Monitor concurrent WebSocket connections
3. **Memory Usage**: In-memory storage has limits
4. **Regional Deployment**: Deploy closer to your users

### Optimization Settings

For better performance on Render:

```yaml
# In render.yaml, you can adjust:
envVars:
  - key: ARYA_MAX_CONNECTIONS
    value: 500              # Adjust based on plan
  - key: ARYA_WS_QUEUE_SIZE
    value: 50               # Reduce for memory optimization
  - key: ARYA_TOPIC_MAX_HISTORY
    value: 50               # Reduce for memory optimization
```

## 🔒 Security Best Practices

### Production Security

1. **CORS Configuration**:
   ```yaml
   - key: ARYA_CORS_ORIGINS
     value: "https://yourdomain.com,https://anotherdomain.com"
   ```

2. **Rate Limiting**: Consider adding rate limiting middleware

3. **HTTPS Only**: Render provides HTTPS by default

4. **Environment Secrets**: Use Render's environment variables for sensitive data

### Monitoring Security

- Monitor failed connection attempts
- Watch for unusual traffic patterns
- Set up alerts for error spikes

## 🚨 Troubleshooting

### Common Issues

1. **Build Failures**:
   - Check `requirements.txt` is present
   - Verify Python version compatibility
   - Check build logs for missing dependencies

2. **Start Command Issues**:
   - Ensure `start.sh` is executable (`chmod +x start.sh`)
   - Verify `PYTHONPATH` is correctly set
   - Check that main application file exists

3. **Connection Issues**:
   - Verify port is set to 10000 (Render requirement)
   - Check health endpoint responds
   - Monitor application logs

4. **Memory Issues**:
   - Monitor memory usage in dashboard
   - Reduce `ARYA_TOPIC_MAX_HISTORY` if needed
   - Consider upgrading plan

### Debug Steps

1. **Check Logs**:
   ```bash
   # In Render dashboard, check logs for:
   # - Python import errors
   # - Configuration issues
   # - Runtime errors
   ```

2. **Test Locally**:
   ```bash
   # Test with production-like settings
   export ARYA_ENV=production
   export ARYA_PORT=10000
   export PYTHONPATH=src
   python src/main.py
   ```

3. **Health Check Debug**:
   ```bash
   curl -v https://your-service-url.onrender.com/health
   ```

## 🔄 Continuous Deployment

### Auto-Deploy Setup

Render automatically deploys when you push to your connected branch:

1. **Branch Configuration**: Set to `master` or `main` in render.yaml
2. **Auto-Deploy**: Enabled by default
3. **Build Notifications**: Configure in Render dashboard

### Deployment Best Practices

1. **Staging Environment**: Create separate service for testing
2. **Environment Branches**: Use different branches for different environments
3. **Health Checks**: Always test health endpoint after deployment
4. **Rollback Plan**: Keep previous deployments available

## 📊 Cost Optimization

### Free Tier Usage

- Render offers free tier with limitations
- Services sleep after 15 minutes of inactivity
- 750 hours/month limit across all services

### Production Costs

- Standard plan: ~$7/month (1GB RAM, always-on)
- Pro plan: ~$25/month (2GB RAM, more CPU)
- Additional features: Custom domains, team features

### Cost-Saving Tips

1. Use appropriate plan size
2. Monitor resource usage
3. Optimize memory usage in application
4. Consider regional deployment costs

---

## 📞 Support

For deployment issues:

1. **Render Documentation**: [render.com/docs](https://render.com/docs)
2. **Render Support**: Available through dashboard
3. **Application Logs**: Check Render dashboard for application-specific issues
4. **GitHub Issues**: For application-related problems

## 🎯 Next Steps

After successful deployment:

1. **Set up monitoring** and alerts
2. **Configure custom domain** (if needed)
3. **Set up staging environment** for testing
4. **Implement proper CORS** configuration
5. **Add authentication** if required
6. **Scale based on usage** patterns

Your Arya pub-sub system is now ready for production use on Render! 🚀