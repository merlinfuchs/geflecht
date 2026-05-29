package database

type DatabaseType string

const (
	DatabaseTypePostgres   DatabaseType = "postgres"
	DatabaseTypeS3         DatabaseType = "s3"
	DatabaseTypeClickhouse DatabaseType = "clickhouse"
)

type Database[CONN Connection, DEF Definition, CLIENT any] interface {
	Client(p CONN) CLIENT
	Definition() DEF
}

type Connection interface {
	DatabaseType() DatabaseType
	dbConnection() any
}

type Definition interface {
	DatabaseType() DatabaseType
	dbDefinition()
}
