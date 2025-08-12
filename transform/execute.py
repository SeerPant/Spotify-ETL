import sys, time
import os 
from pyspark.sql import SparkSession
import pyspark.sql.types as T
import pyspark.sql.functions as F
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__),'..'))) 
from utility.utility import setup_logging, format_time

#Creating a function that returns a spark session 
def create_spark_session():
    """Initialize Spark session.""" 
    return SparkSession.builder.appName("SpotifyDataTransform").getOrCreate() 

#Function to perform some cleaning and writing after loading extracted data 

def load_and_clean(logger,spark, input_dir, output_dir):
    """Stage1: Load data, drop duplicates, remove nulls, save cleaned data"""

    #Defining schemas for artists, recommendations, tracks 
    artists_schema = T.StructType([
        T.StructField("id", T.StringType(), False),
        T.StructField("followers", T.FloatType(), True),
        T.StructField("genres", T.StringType(), True), 
        T.StructField("name", T.StringType(), True),
        T.StructField("popularity", T.IntegerType(),True)
    ])

    recommendations_schema = T.StructType([
        T.StructField("id", T.StringType(), False),
        T.StructField("related_ids", T.ArrayType(T.StringType()),True)
    ])

    tracks_schema = T.StructType([
        T.StructField("id",T.StringType(), False), 
        T.StructField("name", T.StringType(), True),
        T.StructField("popularity", T.IntegerType(), True),
        T.StructField("duration_ms", T.IntegerType(), True),
        T.StructField("explicit",T.IntegerType(), True),
        T.StructField("artists", T.StringType(), True), 
        T.StructField("id_artists",T.StringType(), True),
        T.StructField("release_date",T.StringType(), True),
        T.StructField("danceability", T.FloatType(), True),
        T.StructField("energy", T.FloatType(), True),
        T.StructField("key", T.IntegerType(), True), 
        T.StructField("loudness", T.FloatType(), True), 
        T.StructField("mode", T.IntegerType(), True), 
        T.StructField("speechiness", T.FloatType(), True), 
        T.StructField("instrumentalness", T.FloatType(), True),
        T.StructField("liveness", T.FloatType(), True), 
        T.StructField("valence", T.FloatType(), True), 
        T.StructField("tempo",T.FloatType(), True),
        T.StructField("time_signature", T.IntegerType(), True)

    ])


    #loading data into created schemas
    artists_df = spark.read.schema(artists_schema).csv(os.path.join(input_dir, "artists.csv"), header = True);
    recommendations_df = spark.read.schema(recommendations_schema).json(os.path.join(input_dir,"fixed_da.json")); 
    tracks_df = spark.read.schema(tracks_schema).csv(os.path.join(input_dir,"tracks.csv"), header = True)

    #little cleaning by removing duplicates 
    artists_df = artists_df.dropDuplicates(["id"]).filter(F.col("id").isNotNull())
    recommendations_df = recommendations_df.dropDuplicates(["id"]).filter(F.col("id").isNotNull())
    tracks_df = tracks_df.dropDuplicates(["id"]).filter(F.col("id").isNotNull())

    #writing processed dataframes in parquet format 
    #parquet format is optimized and implements efficient compression techniques 
    artists_df.write.mode("overwrite").parquet(os.path.join(output_dir,"stage1","artists"))
    recommendations_df.write.mode("overwrite").parquet(os.path.join(output_dir,"stage1","recommendations"))
    tracks_df.write.mode("overwrite").parquet(os.path.join(output_dir,"stage1","tracks"))

    logger.info("Stage 1: Cleaned data saved")
    return artists_df, recommendations_df, tracks_df


#Function that creates a master table using the dataframes so created
def create_master_table(logger,output_dir, artists_df, recommendations_df, tracks_df):
    """Stage 2: Create master table by joining artists,tracks and recommendations"""

    tracks_df = tracks_df.withColumn("id_artists_array", F.from_json(F.col("id_artists"),F.ArrayType(F.StringType())))
    tracks_exploded = tracks_df.select("id","name","popularity","id_artists_array").withColumn("artists_id",F.explode("id_artists_array"))

    #Joining tracks with artists 
    master_df = tracks_exploded.join(artists_df, tracks_exploded.artists_id == artists_df.id, "left").select(
        tracks_exploded.id.alias("track_id"),
        tracks_exploded.name.alias("track_name"),
        tracks_exploded.popularity.alias("track_popularity"),
        artists_df.id.alias("artist_id"),
        artists_df.name.alias("artist_name"),
        artists_df.followers,
        artists_df.genres,
        artists_df.popularity.alias("artist_popularity")

    )

    #Joining with recommendations
    master_df = master_df.join(recommendations_df, master_df.artist_id == recommendations_df.id,"left").select(
        master_df.track_id,
        master_df.track_name,
        master_df.track_popularity,
        master_df.artist_id,
        master_df.artist_name,
        master_df.followers,
        master_df.genres,
        master_df.artist_popularity,
        recommendations_df.related_ids
    )

    #Save master table
    master_df.write.mode("overwrite").parquet(os.path.join(output_dir, "stage2", "master_table"))
    logger.info("Stage 2: Master table saved")

#Function to create new datasets with usefful information 
def create_query_table(logger,output_dir, artists_df, recommendations_df, tracks_df):
    """Stage 3: Create query optimized tables"""

    recommendations_exploded = recommendations_df.withColumn("related_id", F.explode("related_ids")).select(
        "id", "related_id"
    )
    recommendations_exploded.write.mode("overwrite").parquet(os.path.join(output_dir,"stage3","recommendations_exploded"))

    # tracks_exploded = tracks_df.withColumn("id_artists_array", F.from_json(F.col("id_artists"),T.ArrayType(T.StringType()))).withColumn(
    #     "artist_id", F.explode("id_artists_array").select(
    #         "id","artist_id"
    #     )
    # )
    tracks_exploded = tracks_df \
    .withColumn("id_artists_array", F.from_json(F.col("id_artists"), T.ArrayType(T.StringType()))) \
    .withColumn("artist_id", F.explode("id_artists_array")) \
    .select("id", "artist_id")  # only keep track id and artist id


    tracks_exploded.write.mode("overwrite").parquet(os.path.join(output_dir,"stage3","artist_track"))

    tracks_metadata = tracks_df.select(
        "id","name","popularity","duration_ms","danceability","energy","tempo"
    )

    tracks_metadata.write.mode("overwrite").parquet(os.path.join(output_dir,"stage3","track_metadata"))

    artists_metadata = artists_df.select("id","name","followers","popularity")
    artists_metadata.write.mode("overwrite").parquet(os.path.join(output_dir,"stage3","artist_metadata"))

    logger.info("Stage 3: Query-optimized tables saved")



if __name__ == "__main__":
    logger = setup_logging("load.log")

    if len(sys.argv) !=3: 
        print("Usasys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__),'..'))) ge: python script.py <input dir> <output dir>")
        sys.exit(1)

    logger.info("Transform stage started")
    start = time.time()
    input_dir = sys.argv[1]
    output_dir = sys.argv[2]

    spark = create_spark_session()

    artists_df, recommendations_df, tracks_df = load_and_clean(logger,spark, input_dir, output_dir)
    create_master_table(logger,output_dir,artists_df,recommendations_df,tracks_df)
    create_query_table(logger,output_dir, artists_df, recommendations_df, tracks_df) 

    end = time.time()
    logger.info("Transformation pipeline completed")
    logger.info(f"Total time taken {format_time(end-start)}")