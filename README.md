# Real-Time ML Feature Engineering Pipeline

## Setup and Execution

### Prerequisites
- Docker and Docker Compose
- Minimum 4GB RAM allocated to Docker

### Starting the Pipeline
Run the following command in the root of the project to build and start all services in detached mode:
```bash
docker-compose up --build -d
```

### Services
1. **Zookeeper** (`:2181`)
2. **Kafka** (`:9092`)
3. **Flink JobManager** (`:8081`): Access the Flink UI at `http://localhost:8081`.
4. **Flink TaskManager**
5. **Producer**: Simulates events and seeds metadata.
6. **Flink Job Submitter**: Submits the `feature_pipeline.py` script to Flink.
7. **Dashboard** (`:8000`): Access the dashboard at `http://localhost:8000`.

### Verifying the Setup
1. Open your browser and navigate to `http://localhost:8000`.
2. Enter the test `user_id` from `submission.json` (e.g., `user_binge_1`) to view near real-time feature updates.
3. Observe the "Pipeline Metrics" card to see:
   - Late Events Dropped by Flink.
   - Watermark lag.
   - Feature freshness.

### Shutting Down
To gracefully stop all services:
```bash
docker-compose down
```
