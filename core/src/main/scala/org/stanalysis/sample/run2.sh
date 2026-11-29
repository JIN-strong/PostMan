spark-submit --class org.stanalysis.sample.NoSaveTestOnlineAll   --master yarn --deploy-mode cluster --num-executors 5 --executor-cores 7 --executor-memory 16g hdfs://localhost:9000/user/example/newjar/st-analysis-NoSaveTest.jar hdfs://localhost:9000/user/example/mydata/1000wpoints/ hdfs://localhost:9000/user/example/mydata/OSM2015_road-network/1kwOSM2015_road-network.csv hdfs://localhost:9000/user/example/mydata/OSM2015_roads/1kwOSM2015_roads.csv hdfs://localhost:9000/user/example/mydata/OSM2015_buildings/1kwOSM2015_buildings.csv
pid=$!
wait $pid
