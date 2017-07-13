### Interface to Implement  
`interface SourceFunction<T> extends Function, Serializable {`  
	`void run(SourceContext<T> ctx) throws Exception;`  
	`void cancel();`  
`}`  

`interface ParallelSourceFunction<T> extends SourceFunction<T>`  
* `void run(SourceContext<T> ctx):`  
The main loop to start the source and process elements.  
According to the parallelism, each operator will assign several subtasks to execute operation, thus this interface is something like "thread-oriented programming". Especially for ParallelSourceFunction, we can get the total number of parallel subtasks and the id of this subtask.  
Use the numOfParallelSubtasks and subtask id to consume OTS stream shards. One subtask corresponds to one or more shards depending on the parallelism and the total number of shards.  
Construct a "loop" in the `run` method to fetch the stream records of target shard(s), keep the current offset(shardIterator). In next loop, fetch records from the last loop's offset.  
Because the stream operation of OTS is dynamic, inserting/deleting/updating records to the table may happen when we fetch record using OTS stream SDK. A timeout parameter could be configured to fetch the records. If no records are returned after a specified time, an empty list would be returned to Flink.  
`SourceContext<T> ctx` is used to emit record via its `void collect(T element)` method. After fetching the stream records from ots, the list of records are emit to Flink by `SourceContext` one by one.
* `void cancel():`  
This method is used to break out the fetch loop of `run` method. In the proce `run` method, we may use a flag to determine whether to continue the loop. cancel() could set this flag to false to break out the loop.  
* `open()/close():`  
to build/close OTS client to request data from ots server.
### Time characteristic(TBD)  
Flink supports 3 kinds of time: event time, ingestion time, and processing time.  
All stream records in ots are naturally timestamped, which corresponds to event time in Flink. We could extract timestamp field in each record and emit them using `collectWithTimestamp(T element, long timestamp)` method.
### Fault tolerance(TBD)  
Flink has its own checkpoint mechanism, we could save offset(shardIterator) as a part of operator's state during fetching of stream records to use Flink's checkpoint mechanism.