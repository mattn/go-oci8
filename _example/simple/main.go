// A minimal go-oci8 example: connect, create a table, insert, select.
//
//	go run . scott/tiger@127.0.0.1:1521/FREEPDB1
//
// or set GO_OCI8_CONNECT_STRING instead of passing the argument.
package main

import (
	"database/sql"
	"fmt"
	"log"
	"os"

	_ "github.com/mattn/go-oci8"
)

func main() {
	dsn := os.Getenv("GO_OCI8_CONNECT_STRING")
	if len(os.Args) > 1 {
		dsn = os.Args[1]
	}
	if dsn == "" {
		log.Fatal("usage: simple user/password@host:port/service_name")
	}

	db, err := sql.Open("oci8", dsn)
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	_, err = db.Exec("create table simple_example (id number, name varchar2(100))")
	if err != nil {
		log.Fatal(err)
	}
	defer db.Exec("drop table simple_example purge")

	for i, name := range []string{"apple", "banana", "cherry"} {
		_, err = db.Exec("insert into simple_example (id, name) values (:1, :2)", i+1, name)
		if err != nil {
			log.Fatal(err)
		}
	}

	rows, err := db.Query("select id, name from simple_example order by id")
	if err != nil {
		log.Fatal(err)
	}
	defer rows.Close()

	for rows.Next() {
		var id int
		var name string
		if err := rows.Scan(&id, &name); err != nil {
			log.Fatal(err)
		}
		fmt.Println(id, name)
	}
	if err := rows.Err(); err != nil {
		log.Fatal(err)
	}
}
