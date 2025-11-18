# Databricks notebook source
# MAGIC %md
# MAGIC ### Reading Files From json

# COMMAND ----------

df_json=spark.read.format('json').option('inferSchema',True)\
                                 .option('header',True)\
                                 .option('multiline',False)\
                                 .load('/Volumes/workspace/stream/streaming/jsonsource/drivers.json')        

# COMMAND ----------

df_json.show()

# COMMAND ----------

df_json.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Reading files from csv

# COMMAND ----------

dbutils.fs.ls('/Volumes/workspace/stream/streaming/jsonsource/drivers.json')

# COMMAND ----------

df=spark.read.format('csv').option('inferschema',True).option('header',True).load('/Volumes/workspace/stream/streaming/jsonsource/BigMart Sales.csv')

# COMMAND ----------

df.show()

# COMMAND ----------

df.display()

# COMMAND ----------

df.printSchema()

# COMMAND ----------

df.dtypes

# COMMAND ----------

# MAGIC %md
# MAGIC ###DDL SCHEMA

# COMMAND ----------

my_ddl_schema=''' 

                    Item_Identifier STRING,
                    Item_Weight STRING,
                    Item_Fat_Content STRING, 
                    Item_Visibility DOUBLE,
                    Item_Type STRING,
                    Item_MRP DOUBLE,
                    Outlet_Identifier STRING,
                    Outlet_Establishment_Year INT,
                    Outlet_Size STRING,
                    Outlet_Location_Type STRING, 
                    Outlet_Type STRING,
                    Item_Outlet_Sales DOUBLE 

'''

# COMMAND ----------

df_ddl=spark.read.format('csv').schema(my_ddl_schema).option('header',True).load('/Volumes/workspace/stream/streaming/jsonsource/BigMart Sales.csv')


# COMMAND ----------

df_ddl.display()

# COMMAND ----------

df_ddl.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ### StructType() Schema

# COMMAND ----------

from pyspark.sql.types import *
from pyspark.sql.functions import *

# COMMAND ----------

structType_schema= StructType([ StructField('Item_Identifier',StringType(),True), StructField('Item_Weight',StringType(),True), StructField('Item_Fat_Content',StringType(),True), StructField('Item_Visibility',StringType(),True), StructField('Item_MRP',StringType(),True), StructField('Outlet_Identifier',StringType(),True), StructField('Outlet_Establishment_Year',StringType(),True), StructField('Outlet_Size',StringType(),True), StructField('Outlet_Location_Type',StringType(),True), StructField('Outlet_Type',StringType(),True), StructField('Item_Outlet_Sales',StringType(),True)

])


# COMMAND ----------

df=spark.read.format('csv').schema(structType_schema).option('header',True).load('/Volumes/workspace/stream/streaming/jsonsource/BigMart Sales.csv')

# COMMAND ----------

df.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Select

# COMMAND ----------

df.select('Item_Identifier','Item_Weight','Item_MRP').display()

# COMMAND ----------

df.select(col('Item_Identifier'),col('Item_Weight'),col('Item_MRP')).display()
# using column object ---- prefer to use as when we apply "." we need to specify col object 

# COMMAND ----------

# MAGIC %md
# MAGIC ###Alias

# COMMAND ----------

df.select(col('Item_Identifier').alias('Item_Id')).display()

# COMMAND ----------



# COMMAND ----------

# MAGIC %md
# MAGIC ### FILTER

# COMMAND ----------

df=spark.read.format('csv').option('inferschema',True).option('header',True).load('/Volumes/workspace/stream/streaming/jsonsource/BigMart Sales.csv')

# COMMAND ----------

# MAGIC %md
# MAGIC #### Scenario 1 
# MAGIC filter data with content fat is regular

# COMMAND ----------

df.filter(col('Item_Fat_Content')=='Regular').display()

# COMMAND ----------

# MAGIC %md
# MAGIC ###  Scenario 2
# MAGIC filter on 2 column

# COMMAND ----------

df.filter((col('Item_Weight')< 10) & (col('Item_Type')=='Soft Drinks')).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ###Scenario 3
# MAGIC tier in tier1 , tier 2 and outletsize is null

# COMMAND ----------

df.filter((col('Outlet_Location_Type').isin('Tier 1','Tier 2')) & ( col('Outlet_Size').isNull())).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### withColumnRenamed
# MAGIC change column name with dataframe level

# COMMAND ----------

df.withColumnRenamed('Item_Weight','Item_Wt').display()

# COMMAND ----------

# MAGIC %md
# MAGIC ###withColumn
# MAGIC modiefy column and add column

# COMMAND ----------

# MAGIC %md
# MAGIC ### Scenario 1
# MAGIC add new column

# COMMAND ----------

# lit() this function is used to add constant value to the column
df=df.withColumn('Flag',lit('new'))

# COMMAND ----------

df.display()

# COMMAND ----------

df.withColumn('multiply',col("Item_MRP")*col('Item_Weight')).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Scenario 2
# MAGIC replace column values

# COMMAND ----------

df.withColumn('Item_Fat_Content',regexp_replace(col('Item_Fat_Content'),'Low Fat','LF'))\
  .withColumn('Item_Fat_Content',regexp_replace(col('Item_Fat_Content'),'Regular','R')).display()
# You must pass the column name as a string to withColumn, not as a Column object.
# .withColumn(col('Item_Fat_Content'),regexp_replace(col('Item_Fat_Content'),'Regular','R')).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Type Casting
# MAGIC data type conversion

# COMMAND ----------

df.withColumn('Item_Weight',col('Item_Weight').cast('String')).printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Sort/Order By
# MAGIC

# COMMAND ----------

df.sort(col('Item_Weight').desc()).display()

# COMMAND ----------

df.sort(col('Item_Visibility').asc()).display()

# COMMAND ----------

df.sort(['Item_Weight','Item_Visibility'],ascending=[False,True]).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ###LIMIT

# COMMAND ----------

df.limit(10).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ###DROP COLUMN

# COMMAND ----------

df.drop('Item_Visibility').display()

# COMMAND ----------

df.drop('Flag','Item_MRP').display()

# COMMAND ----------

# MAGIC %md
# MAGIC #INTERMEDIATE LEVEL

# COMMAND ----------

# MAGIC %md
# MAGIC ###DROP DUPLICATES / DEDUP

# COMMAND ----------

df.dropDuplicates().display()


# COMMAND ----------

#drop subset column wise
df.dropDuplicates(['Item_Type']).display()

# COMMAND ----------

df.dropDuplicates(['Item_Fat_Content','Item_Type']).display()

# COMMAND ----------

df.distinct().display()

# COMMAND ----------

# MAGIC %md
# MAGIC ###UNION 

# COMMAND ----------


data1 = [('1','kad'),
        ('2','sid')]
schema1 = 'id STRING, name STRING' 

df1 = spark.createDataFrame(data1,schema1)

data2 = [('3','rahul'),
        ('4','jas')]
schema2 = 'id STRING, name STRING' 

df2 = spark.createDataFrame(data2,schema2)

# COMMAND ----------

# MAGIC %md
# MAGIC union only it will map incorrectly, if column orders are not same

# COMMAND ----------

df1.union(df2).display()

# COMMAND ----------

data1 = [('kad','1'),
        ('sid','2')]
schema1 = 'name STRING, id STRING' 

df1 = spark.createDataFrame(data1,schema1)

# COMMAND ----------

df1.union(df2).display()

# COMMAND ----------

# MAGIC %md
# MAGIC this will resolve unionbyname() function-
# MAGIC it map correctly with column names

# COMMAND ----------

df1.unionByName(df2).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ###initcap()/ lower / upper

# COMMAND ----------

df.select(initcap('Item_Type')).display()

# COMMAND ----------

df.select(lower('Item_Type')).display()

# COMMAND ----------

df.select(upper('Item_Type').alias('Upper Item Type')).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### DATE FUNCTIONS

# COMMAND ----------

df=df.withColumn('curr_date',current_date())

# COMMAND ----------

df.display()

# COMMAND ----------

df = df.withColumn(
  'week after',
  date_add('curr_date', 7)
)

display(df)


# COMMAND ----------

df=df.withColumn('week before',date_sub('curr_date',7))
df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### DATE DIFF

# COMMAND ----------

df.withColumn('date_diff',datediff('curr_date','week before')).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### DATE FORMAT

# COMMAND ----------

df=df.withColumn('week before',date_format('week before','dd-MM-yyyy'))
df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### HANDLING NULLS

# COMMAND ----------

# MAGIC %md
# MAGIC #####DROPPING NULLS

# COMMAND ----------

df.dropna('any').display()

# COMMAND ----------


df.dropna('all').display() # drop in which all columns are null


# COMMAND ----------

df.dropna(subset=['Item_Weight']).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### FILLING NULLS

# COMMAND ----------

df.fillna('Not Available').display()

# COMMAND ----------

df.fillna('Not Available',subset=['Outlet_Size']).display()


# COMMAND ----------

# MAGIC %md
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ###SPLIT AND INDEXING

# COMMAND ----------

df.withColumn('Outlet_Type',split('Outlet_Type',' ')).display()

# COMMAND ----------

df_exp=df.withColumn('Outlet_Type',split('Outlet_Type',' '))
df_exp.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ###EXPLODE
# MAGIC ##### Break the list values into Column values with adding new records

# COMMAND ----------

df_exp.withColumn('Outlet_Type',explode('Outlet_Type')).display()

# COMMAND ----------

df_exp.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### ARRAY_CONTAINS

# COMMAND ----------

df_exp.withColumn('Type1_Flag',array_contains('Outlet_Type','Type1')).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### GROUP BY

# COMMAND ----------

df.groupby('Item_Type').agg(sum("Item_MRP")).display() 

# COMMAND ----------

df.groupby('Item_Type').agg(avg('Item_MRP')).display()

# COMMAND ----------

df.groupby('Item_Type','Outlet_Size').agg(sum('Item_MRP').alias('Total MRP')).display()

# COMMAND ----------

df.groupBy('Item_Type','Outlet_Size').agg(sum('Item_MRP').alias('Total MRP'),avg('Item_MRP').alias('avergae MRP')).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ###COLLECT LIST

# COMMAND ----------


data = [('user1','book1'),
        ('user1','book2'),
        ('user2','book2'),
        ('user2','book4'),
        ('user3','book1')]

schema = 'user string, book string'

df_book = spark.createDataFrame(data,schema)

df_book.display()

# COMMAND ----------

df_book.groupBy('user').agg(collect_list('book')).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ###PIVOT
# MAGIC
# MAGIC one Column - as values of each records, and
# MAGIC other column - values become column name
# MAGIC then apply aggregation function for values

# COMMAND ----------

df.groupby('Item_Type').pivot('Outlet_Size').agg(sum('Item_MRP')).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ###WHEN OTHERWISE

# COMMAND ----------

df.withColumn('Flag',when((col('Item_Type')=='Soft Drinks') | (col('Item_Type')=='Hard Drinks'),'Drink').otherwise('no')).display()

# COMMAND ----------

df=df.withColumn('veg_flag',when(col('Item_Type')=='Meat','non veg').otherwise('veg'))
df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC Scenario 2

# COMMAND ----------

df.withColumn('veg_exp_flag',when((col('veg_flag')=='veg') & (col('Item_MRP')<100),'Veg_Inexpensive')\
    .when((col('veg_flag')=='veg') & (col('Item_MRP')>100),'Veg_Expensive').otherwise('Non_veg')
    ).display()


# COMMAND ----------

# MAGIC %md
# MAGIC # JOINS
# MAGIC INNER JOIN
# MAGIC LEFT JOIN
# MAGIC RIGHT JOIN
# MAGIC FULL JOIN
# MAGIC ANTI JOIN

# COMMAND ----------


dataj1 = [('1','gaur','d01'),
          ('2','kit','d02'),
          ('3','sam','d03'),
          ('4','tim','d03'),
          ('5','aman','d05'),
          ('6','nad','d06')] 

schemaj1 = 'emp_id STRING, emp_name STRING, dept_id STRING' 

df1 = spark.createDataFrame(dataj1,schemaj1)

dataj2 = [('d01','HR'),
          ('d02','Marketing'),
          ('d03','Accounts'),
          ('d04','IT'),
          ('d05','Finance')]

schemaj2 = 'dept_id STRING, department STRING'

df2 = spark.createDataFrame(dataj2,schemaj2)

# COMMAND ----------

df1.display()
df2.display()


# COMMAND ----------

df1.join(df2,df1['dept_id']==df2['dept_id'],'inner').display()

# COMMAND ----------

df1.join(df2,df1['dept_id']==df2['dept_id'],'inner').display()

# COMMAND ----------

df1.join(df2,on='dept_id',how='inner').display()

# COMMAND ----------

df1.join(df2,on='dept_id',how='left').display()
df1.join(df2,on='dept_id',how='right').display()

# COMMAND ----------

# MAGIC %md
# MAGIC #####ANTI JOIN
# MAGIC first df1 only, exclude records those are present in  df2

# COMMAND ----------

df1.join(df2,on="dept_id",how='anti').display()


# COMMAND ----------

# MAGIC %md
# MAGIC ###WINDOW FUNCTION
# MAGIC row number\
# MAGIC rank\
# MAGIC dense_rank
# MAGIC

# COMMAND ----------

from pyspark.sql.window import Window

# COMMAND ----------

df.withColumn('rowCol',row_number().over(Window.orderBy('Item_Identifier'))).display()

# COMMAND ----------

# MAGIC %md
# MAGIC #### RANK VS DENSE RANK

# COMMAND ----------

df.withColumn('rank',rank().over(Window.orderBy(col('Item_Identifier')))).display()

# COMMAND ----------

df.withColumn('rank',rank().over(Window.orderBy(col('Item_Identifier').desc())))\
    .withColumn('dense_rank',dense_rank().over(Window.orderBy(col('Item_Identifier').desc()))).display()

# COMMAND ----------

# MAGIC %md
# MAGIC #### Cummulative Functions

# COMMAND ----------

df.display()

# COMMAND ----------

df.withColumn('cumsum',sum('Item_MRP').over(Window.orderBy('Item_Type').rowsBetween(Window.unboundedPreceding,Window.currentRow))).display()

# COMMAND ----------

df.withColumn('TotalSum',sum('Item_MRP').over(Window.orderBy('Item_Type').rowsBetween(Window.unboundedPreceding,Window.unboundedFollowing))).display()

# COMMAND ----------

