# storm
Scalable Training, Orchestration, Replication and Machine Learning Model Deployment

```
docker build -t storm-base:0.1 .

docker run --rm storm-base:0.1

docker network create storm-net

docker network ls

docker run -d --name storm-test-1 --network storm-net storm-base:0.1 sleep infinity

docker run -d --name storm-test-2 --network storm-net storm-base:0.1 sleep infinity

docker exec storm-test-1 python -c "import socket; print(socker.getsocketbyname('storm-test-2'))"

docker rm -f sotorm-test-1

docker rm -f sotorm-test-2

docker run -d \
  --name storm-head \
  --hostname storm-head \
  --network storm-net \
  --cpus=1 \
  --memory=3g \
  --shm-size=512m \
  -p 8265:8265 \
  -p 6379:6379 \
  storm-base:0.2 \
  ray start --head \
    --port=6379 \
    --dashboard-host=0.0.0.0 \
    --dashboard-port=8265 \
    --num-cpus=0 \
    --object-store-memory=300000000 \
    --disable-usage-stats \
    --block

docker run -d \
  --name storm-worker-1 \
  --hostname storm-worker-1 \
  --network storm-net \
  --cpus=2 \
  --memory=3g \
  --shm-size=512m \
  storm-base:0.2 \
  ray start \
    --address=storm-head:6379 \
    --num-cpus=2 \
    --object-store-memory=300000000 \
    --disable-usage-stats \
    --block

docker run -d \
  --name storm-worker-2 \
  --hostname storm-worker-2 \
  --network storm-net \
  --cpus=2 \
  --memory=3g \
  --shm-size=512m \
  storm-base:0.2 \
  ray start \
    --address=storm-head:6379 \
    --num-cpus=2 \
    --object-store-memory=300000000 \
    --disable-usage-stats \
    --block

docker ps

docker exec storm-head ray status
```