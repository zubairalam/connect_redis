package connect_redis

import (
	"net"
	"testing"
	"time"
)

func TestConnectionPoolCreateConnection2(t *testing.T) {
	// create config object
	config := &Config{
		Address:     "localhost:6379",
		MaxPoolSize: 10,
		Timeout:     3 * time.Second,
	}

	// create pool object
	pool := &ConnectionPool{
		connections: make(chan net.Conn, config.MaxPoolSize),
		config:      config,
	}

	// create a new connection
	conn, err := pool.createConnection()
	if err != nil {
		t.Errorf("New connection creation failed: %s", err)
	}

	// test it
	err = pool.testConnection(conn)
	if err != nil {
		t.Errorf("Test connection failed: %s", err)
	}

	// add it back to the pool
	pool.putConnection(conn)
}

func TestConnectionPoolTestConnection2(t *testing.T) {
	config := &Config{
		Address:     "localhost:6379",
		MaxPoolSize: 10,
		Timeout:     3 * time.Second,
	}

	pool := &ConnectionPool{
		connections: make(chan net.Conn, config.MaxPoolSize),
		config:      config,
	}

	conn, err := pool.createConnection()
	if err != nil {
		t.Errorf("New connection creation failed: %s", err)
	}

	err = pool.testConnection(conn)
	if err != nil {
		t.Errorf("Test connection failed: %s", err)
	}
}
