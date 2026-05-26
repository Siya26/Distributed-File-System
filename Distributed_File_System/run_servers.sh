#!/bin/bash

# run_servers.sh
# Usage: ./run_servers.sh [start|stop|test]

case "$1" in
  start)
    echo "Starting all services..."
    
    # Start Main Server first
    echo "Starting Main Server..."
    python3 -m server.main_server &
    MAIN_PID=$!
    sleep 3  # Wait for main server to initialize
    
    # Start Load Balancer
    echo "Starting Load Balancer..."
    python3 -m server.load_balancer &
    LB_PID=$!
    sleep 5  # Extra wait for load balancer initialization
    
    # Start Edge Servers with staggered startup
    declare -a EDGE_PIDS
    for i in {1..10}; do
      PORT=$((50052 + i))
      SERVER_ID="edge-$i"
      echo "Starting Edge Server $SERVER_ID on port $PORT..."
      python3 -m server.edge_server $PORT localhost:50052 $SERVER_ID localhost:50051 &
      EDGE_PIDS+=($!)
      sleep 1  # Add delay between server starts
    done

    # Save PIDs and verify
    echo "$MAIN_PID $LB_PID ${EDGE_PIDS[@]}" > server_pids.txt
    echo "All services started. Performing health checks..."
    
    # Verify load balancer registration
    echo "Registered edge servers:"
    grep "Registered edge server" <(ps aux | grep edge_server) || echo "No registrations found"
    ;;

  stop)
    echo "Stopping all services..."
    if [ -f server_pids.txt ]; then
      kill $(cat server_pids.txt) 2>/dev/null
      rm server_pids.txt
      echo "Services stopped"
    else
      echo "No running services found"
    fi
    ;;

  test)
    echo "Starting scale test..."
    python3 scale_test.py -c 10
    ;;

  *)
    echo "Usage: ./run_servers.sh [start|stop|test]"
    exit 1
    ;;
esac