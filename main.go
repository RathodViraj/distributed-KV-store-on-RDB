package main

import (
	"log"
	"os"
	"time"

	"kv-sharding-replica/distribustion"
	rep "kv-sharding-replica/distribustion/replicas"
	"kv-sharding-replica/distribustion/sharding"

	"github.com/joho/godotenv"
)

func ensureTable(c *distribustion.Conn) {
	create := `CREATE TABLE IF NOT EXISTS ` + "`" + c.Name + "`" + ` (
		dbkey varchar(50) PRIMARY KEY,
		dbvalue varchar(100),
		expired_at int
	)`
	if _, err := c.DB.Exec(create); err != nil {
		log.Fatal("create table ", c.Name, ": ", err)
	}
}

func main() {
	// Load environment variables from .env file
	if err := godotenv.Load(); err != nil {
		log.Fatal("Error loading .env file: ", err)
	}

	// Get database names from environment variables
	primaryOneDB := os.Getenv("PRIMARY_SHARD_ONE_DB")
	primaryTwoDB := os.Getenv("PRIMARY_SHARD_TWO_DB")
	replicaOneDB := os.Getenv("REPLICA_SHARD_ONE_DB")
	replicaTwoDB := os.Getenv("REPLICA_SHARD_TWO_DB")
	tableName := os.Getenv("TABLE_NAME")

	if primaryOneDB == "" || primaryTwoDB == "" || replicaOneDB == "" || replicaTwoDB == "" || tableName == "" {
		log.Fatal("Missing required environment variables for database names")
	}

	// Connect to databases
	primaryOne := distribustion.Connect(primaryOneDB, tableName)
	defer primaryOne.DB.Close()
	primaryTwo := distribustion.Connect(primaryTwoDB, tableName)
	defer primaryTwo.DB.Close()

	replicaOne := distribustion.Connect(replicaOneDB, tableName)
	defer replicaOne.DB.Close()
	replicaTwo := distribustion.Connect(replicaTwoDB, tableName)
	defer replicaTwo.DB.Close()

	// Ensure schema exists on both primaries and replicas
	ensureTable(primaryOne)
	ensureTable(primaryTwo)
	ensureTable(replicaOne)
	ensureTable(replicaTwo)

	// Wire primary and replica managers
	prim := sharding.NewShardedDB(primaryOne, primaryTwo)
	repl := rep.NewShardedDB(replicaOne, replicaTwo, prim)

	// Start background workers
	go prim.HardDeleteWorker()
	go repl.SyncReplicas()

	// Write two keys, one per shard
	if err := prim.Upsert("b_first_shard_one_key", "value1", int(time.Now().Add(2*time.Minute).Unix())); err != nil {
		log.Println("upsert shard1:", err)
	}
	if err := prim.Upsert("t_first_shard_two_key", "value2", int(time.Now().Add(2*time.Minute).Unix())); err != nil {
		log.Println("upsert shard2:", err)
	}

	// Allow replica sync to catch up
	log.Println("waiting for replica sync...")
	time.Sleep(6 * time.Second)

	// Read from replicas
	log.Println("--- Replica GetAll() after initial upserts ---")
	if err := repl.GetAll(); err != nil {
		log.Println("repl GetAll:", err)
	}

	log.Println("--- Replica GetFromKey() shard1 ---")
	repl.GetFromKey("b_first_shard_one_key")
	log.Println("--- Replica GetFromKey() shard2 ---")
	repl.GetFromKey("t_first_shard_two_key")

	// Soft delete one key on primary, then read via replicas
	if err := prim.Delete("b_first_shard_one_key"); err != nil {
		log.Println("delete shard1:", err)
	}
	log.Println("waiting for replica sync after delete...")
	time.Sleep(6 * time.Second)
	log.Println("--- Replica GetAll() after delete ---")
	if err := repl.GetAll(); err != nil {
		log.Println("repl GetAll:", err)
	}
	log.Println("--- Replica GetFromKey() deleted key (expect not found) ---")
	repl.GetFromKey("b_first_shard_one_key")

	// Short TTL key to see expiry flow
	if err := prim.Upsert("m_temp_short", "temp", int(time.Now().Add(3*time.Second).Unix())); err != nil {
		log.Println("upsert short ttl:", err)
	}
	time.Sleep(6 * time.Second)
	log.Println("--- Replica GetFromKey() expired key (expect not found) ---")
	repl.GetFromKey("m_temp_short")
}
