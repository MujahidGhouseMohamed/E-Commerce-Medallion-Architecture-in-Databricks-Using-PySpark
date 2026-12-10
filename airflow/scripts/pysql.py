from pyspark.sql import SparkSession
import os
os.environ.pop("SPARK_HOME", None)
spark = SparkSession.builder \
    .appName("MySQLIntegration") \
    .config("spark.jars.packages", "com.mysql:mysql-connector-j:8.0.33") \
    .getOrCreate()

host = os.getenv("MYSQL_HOST", "localhost")
jdbc_url = f"jdbc:mysql://{host}:3306/newdb"
connection_properties = {
    "user": os.getenv("MYSQL_USER"),
    "password": os.getenv("MYSQL_PWD"),
    "driver": "com.mysql.cj.jdbc.Driver"
}

customers_df = spark.read.jdbc(url=jdbc_url, table="customers", properties=connection_properties)
products_df = spark.read.jdbc(url=jdbc_url, table="products", properties=connection_properties)
orders_df = spark.read.jdbc(url=jdbc_url, table="orders", properties=connection_properties)

customers_df.show()
products_df.show()
orders_df.show()

customers_df.groupBy("city").count().show(4)

products_df.filter(products_df.supplier_id.isNull()).show()
orders_df=orders_df.na.fill({"shipped_date":"date is unavailable","coupon_code":"no coupon available"})
orders_df=orders_df.na.fill(0)
orders_df.show()
orders_df.distinct().show()

new_table=orders_df.join(customers_df,on="customer_id",how="left_semi")
new_table2=orders_df.join(customers_df,on="customer_id",how="left_anti")
new_table.show(10)
new_table2.show(10)


orders_df.write.jdbc(
 url=jdbc_url,
 table="orders_new",
 mode="overwrite",
 properties=connection_properties
)

spark.stop()
