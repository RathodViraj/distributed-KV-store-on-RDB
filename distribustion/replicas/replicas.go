package replicas

import (
	"database/sql"
	"fmt"
	"kv-sharding-replica/distribustion"
	"kv-sharding-replica/distribustion/sharding"
	"log"
	"strings"
	"time"
)

type KV struct {
	key        string
	value      string
	expired_at int
}

type ReplicaDBs struct {
	ReplicaOne  *distribustion.Conn
	ReplicaTwo  *distribustion.Conn
	PrimariyDBs *sharding.PrimaryDBs
}

func NewShardedDB(shardOne, shardTwo *distribustion.Conn, pdbs *sharding.PrimaryDBs) *ReplicaDBs {
	return &ReplicaDBs{
		ReplicaOne:  shardOne,
		ReplicaTwo:  shardTwo,
		PrimariyDBs: pdbs,
	}
}

func (kv *ReplicaDBs) GetAll() error {
	fmt.Printf("KEY\tVALUE\tTTL\n")
	query := `SELECT dbkey, dbvalue, expired_at FROM ` + "`" + kv.ReplicaOne.Name + "`" + ` WHERE expired_at > unix_timestamp(CURRENT_TIMESTAMP)`
	rows, err := kv.ReplicaOne.DB.Query(query)
	if err != nil {
		return err
	}
	kv.printRows(rows)

	rows, err = kv.ReplicaTwo.DB.Query(query)
	if err != nil {
		return err
	}
	kv.printRows(rows)

	return nil
}

func (kv *ReplicaDBs) printRows(rows *sql.Rows) {
	defer rows.Close()
	for rows.Next() {
		var kv KV
		if err := rows.Scan(&kv.key, &kv.value, &kv.expired_at); err != nil {
			log.Println(err)
		} else {
			fmt.Printf("%s\t%s\t%d\n", kv.key, kv.value, kv.expired_at-int(time.Now().Unix()))
		}
	}
}

func (kv *ReplicaDBs) GetFromKey(key string) {
	key = strings.ToLower(key)
	if key == "" {
		return
	}

	query := `SELECT dbkey, dbvalue, expired_at FROM ` + "`" + kv.ReplicaOne.Name + "`" + ` WHERE dbkey = ? AND expired_at > unix_timestamp(CURRENT_TIMESTAMP)`

	var row *sql.Row
	if kv.isShardOne(rune(key[0])) {
		row = kv.ReplicaOne.DB.QueryRow(query, key)
	} else {
		row = kv.ReplicaTwo.DB.QueryRow(query, key)
	}

	if row == nil {
		fmt.Printf("No entry found with key %s\n", key)
		return
	}

	var _kv KV
	if err := row.Scan(&_kv.key, &_kv.value, &_kv.expired_at); err != nil {
		log.Println(err)
	} else {
		fmt.Printf("%s\t%s\t%d\n", _kv.key, _kv.value, _kv.expired_at-int(time.Now().Unix()))
	}
}

func (kv *ReplicaDBs) isShardOne(firstChar rune) bool {
	return firstChar <= 'm'
}

func (kv *ReplicaDBs) SyncReplicas() {
	for {
		// Replicate shard one -> replica one
		if _, err := kv.ReplicaOne.DB.Exec(`TRUNCATE TABLE ` + "`" + kv.ReplicaOne.Name + "`"); err != nil {
			log.Println("truncate replica one:", err)
		} else {
			insertQueryOne := `INSERT INTO ` + "`" + kv.ReplicaOne.Name + "`" + ` (dbkey, dbvalue, expired_at) VALUES (?, ?, ?)`
			if insertStmtOne, err := kv.ReplicaOne.DB.Prepare(insertQueryOne); err != nil {
				log.Println(err)
			} else {
				kv.copyFromPrimary(insertStmtOne, kv.PrimariyDBs.ShardOne.DB, kv.ReplicaOne.Name)
			}
		}

		// Replicate shard two -> replica two
		if _, err := kv.ReplicaTwo.DB.Exec(`TRUNCATE TABLE ` + "`" + kv.ReplicaTwo.Name + "`"); err != nil {
			log.Println("truncate replica two:", err)
		} else {
			insertQueryTwo := `INSERT INTO ` + "`" + kv.ReplicaTwo.Name + "`" + ` (dbkey, dbvalue, expired_at) VALUES (?, ?, ?)`
			if insertStmtTwo, err := kv.ReplicaTwo.DB.Prepare(insertQueryTwo); err != nil {
				log.Println(err)
			} else {
				kv.copyFromPrimary(insertStmtTwo, kv.PrimariyDBs.ShardTwo.DB, kv.ReplicaTwo.Name)
			}
		}

		// Sleep between syncs to avoid tight loop
		time.Sleep(5 * time.Second)
	}
}

func (kv *ReplicaDBs) copyFromPrimary(insertStmt *sql.Stmt, primary *sql.DB, tableName string) {
	defer insertStmt.Close()

	copyQuery := `SELECT dbkey, dbvalue, expired_at FROM ` + "`" + tableName + "`" + ` WHERE expired_at > unix_timestamp(CURRENT_TIMESTAMP)`
	rows, err := primary.Query(copyQuery)
	if err != nil {
		log.Println(err)
		return
	}
	defer rows.Close()

	for rows.Next() {
		var kv KV
		if err := rows.Scan(&kv.key, &kv.value, &kv.expired_at); err != nil {
			log.Println(err)
			continue
		}

		if _, err := insertStmt.Exec(kv.key, kv.value, kv.expired_at); err != nil {
			log.Println(err)
		}
	}
}
