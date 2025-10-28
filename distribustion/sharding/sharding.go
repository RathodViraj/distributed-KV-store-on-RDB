package sharding

import (
	"fmt"
	"kv-sharding-replica/distribustion"
	"log"
	"strings"
	"time"
)

type PrimaryDBs struct {
	ShardOne *distribustion.Conn
	ShardTwo *distribustion.Conn
}

func NewShardedDB(shardOne, shardTwo *distribustion.Conn) *PrimaryDBs {
	return &PrimaryDBs{
		ShardOne: shardOne,
		ShardTwo: shardTwo,
	}
}

func (kv *PrimaryDBs) Upsert(key, value string, ttl int) error {
	if key == "" || value == "" || ttl < int(time.Now().Unix()) {
		return fmt.Errorf("invalid arrguments: key=%s, value=%s, expiredAt=%d", key, value, ttl)
	}

	key = strings.ToLower(key)

	// Use explicit columns and VALUES to avoid column order assumptions
	query := `REPLACE INTO ` + "`" + kv.ShardOne.Name + "`" + ` (dbkey, dbvalue, expired_at) VALUES (?, ?, ?)`

	if kv.isShardOne(rune(key[0])) {
		_, err := kv.ShardOne.DB.Exec(query, key, value, ttl)
		return err
	}

	_, err := kv.ShardTwo.DB.Exec(query, key, value, ttl)
	return err
}

func (kv *PrimaryDBs) Delete(key string) error {
	key = strings.ToLower(key)
	if key == "" {
		return fmt.Errorf("invalid key")
	}

	query := `UPDATE ` + "`" + kv.ShardOne.Name + "`" + ` SET expired_at = -1 WHERE dbkey = ?`

	if kv.isShardOne(rune(key[0])) {
		_, err := kv.ShardOne.DB.Exec(query, key)
		return err
	}

	_, err := kv.ShardTwo.DB.Exec(query, key)
	return err
}

func (kv *PrimaryDBs) isShardOne(firstChar rune) bool {
	return firstChar <= 'm'
}

func (kv *PrimaryDBs) HardDeleteWorker() {
	for {
		time.Sleep(1 * time.Minute)

		queryOne := `DELETE FROM ` + "`" + kv.ShardOne.Name + "`" + ` WHERE expired_at <= unix_timestamp(CURRENT_TIMESTAMP)`
		res, err := kv.ShardOne.DB.Exec(queryOne)
		if err != nil {
			log.Println(err)
			continue
		}

		rowsAff, _ := res.RowsAffected()
		log.Println(rowsAff, " Deleted from shard one")

		queryTwo := `DELETE FROM ` + "`" + kv.ShardTwo.Name + "`" + ` WHERE expired_at <= unix_timestamp(CURRENT_TIMESTAMP)`
		res, err = kv.ShardTwo.DB.Exec(queryTwo)
		if err != nil {
			log.Println(err)
			continue
		}

		rowsAff, _ = res.RowsAffected()
		log.Println(rowsAff, " Deleted from shard two")
	}
}
