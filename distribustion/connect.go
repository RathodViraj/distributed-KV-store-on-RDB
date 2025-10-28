package distribustion

import (
	"database/sql"
	"fmt"
	"log"
	"os"

	_ "github.com/go-sql-driver/mysql"
)

type Conn struct {
	Name string
	DB   *sql.DB
}

func Connect(schemaName, name string) *Conn {
	user := os.Getenv("DB_USER")
	password := os.Getenv("DB_PASSWORD")
	host := os.Getenv("DB_HOST")
	port := os.Getenv("DB_PORT")

	if user == "" || password == "" || host == "" || port == "" {
		log.Fatal("Missing required environment variables: DB_USER, DB_PASSWORD, DB_HOST, DB_PORT")
	}

	dns := fmt.Sprintf("%s:%s@tcp(%s:%s)/%s?parseTime=true", user, password, host, port, schemaName)

	db, err := sql.Open("mysql", dns)
	if err != nil {
		log.Fatal(err)
	}

	return &Conn{
		Name: name,
		DB:   db,
	}
}
