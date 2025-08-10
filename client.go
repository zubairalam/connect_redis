package connect_redis

import (
	"fmt"
	"net"
	"time"
)

// A minimal Client
type Client struct {
	pool *ConnectionPool
	addr string
}

// ConnectionPool with support of mutex and timeout
type ConnectionPool struct {
	connections chan net.Conn
	config      *Config
}

// Configuration for a minimal client
type Config struct {
	Address     string        // default = localhost:6379
	MaxPoolSize int           // default = 10
	Timeout     time.Duration // default = 5s
}

// Create a new client instance
func NewClient(config Config) (*Client, error) {
	if config.Address == "" {
		config.Address = "localhost:6379"
	}
	if config.MaxPoolSize == 0 {
		config.MaxPoolSize = 10
	}
	if config.Timeout == 0 {
		config.Timeout = 5 * time.Second
	}

	pool := &ConnectionPool{
		connections: make(chan net.Conn, config.MaxPoolSize),
		config:      &config,
	}

	client := &Client{
		pool: pool,
		addr: config.Address,
	}

	conn, err := pool.getConnection()
	if err != nil {
		return nil, fmt.Errorf("failed to connect to Redis: %w", err)
	}
	pool.putConnection(conn)

	return client, nil
}

func (p *ConnectionPool) getConnection() (net.Conn, error) {
	select {
	case conn := <-p.connections:
		if err := p.testConnection(conn); err != nil {
			conn.Close()
			return p.createConnection()
		}
		return conn, nil
	default:
		return p.createConnection()
	}
}

func (p *ConnectionPool) testConnection(conn net.Conn) error {
	_, err := conn.Write([]byte("PING\r\n"))
	if err != nil {
		return err
	}

	buffer := make([]byte, 1024)
	conn.SetReadDeadline(time.Now().Add(1 * time.Second))
	_, err = conn.Read(buffer)
	return err
}

func (p *ConnectionPool) createConnection() (net.Conn, error) {
	conn, err := net.DialTimeout("tcp", p.config.Address, p.config.Timeout)
	if err != nil {
		return nil, err
	}
	return conn, nil
}

func (p *ConnectionPool) putConnection(conn net.Conn) {
	if conn == nil {
		return
	}

	select {
	case p.connections <- conn:
		// return the connection object back to the pool
	default:
		// pool is full, no more connection objects can be added
		// this connection object not required then, so close it
		conn.Close()
	}
}
