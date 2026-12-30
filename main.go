// brokoli-plugin-spark runs applications and SQL on Apache Spark as steps of a
// Brokoli pipeline, through Apache Kyuubi or Apache Livy.
package main

import (
	"github.com/Tnsor-Labs/brokoli-plugin-go/action"
	"github.com/Tnsor-Labs/brokoli-plugin-spark/internal/spark"
)

func main() {
	action.Plugin{
		Name: "spark", Version: "0.1.1", Description: "Run applications and SQL on Apache Spark, through Kyuubi or Livy",
		Types: []action.Type{
			{Type: spark.JobType, DisplayName: "Spark job", Description: "Submit a jar or a Python file and wait for the application"},
			{Type: spark.SQLType, DisplayName: "Spark SQL", Description: "Run a SQL script through Kyuubi and take the rows of its last statement"},
		},
		Open: spark.Open, Problem: spark.Problem,
	}.Main()
}
