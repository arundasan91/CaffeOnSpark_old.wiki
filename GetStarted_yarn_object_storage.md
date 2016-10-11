# Integrating Object Storage nodes like OpenStack Swift and Amazon AWS S3 with CaffeOnSpark

GetStarted_yarn wiki focuses on using datasets stored in HDFS. 

* This new guide is modified from the GetStarted_yarn so that data sources stored in object storage nodes such as OpenStack Swift could be directly accessed.
* Data sources in OpenStack Swift is accessed via swift://container.PROVIDER/path. See https://spark.apache.org/docs/1.5.1/storage-openstack-swift.html as a reference.
* Inorder to use datasets stored on Object Storage nodes like Amazon S3 or OpenStack Swift in CaffeOnSpark, we need to reconfigure both Hadoop, Spark and CaffeOnSpark. 

What we expect is to fetch datasets stored in cloud object storage nodes during training. This can eliminate the need of storing files locally, downloading and setting up dataset in each new machine. Please note that the current implementation still uses `lmdb` datasets. Since `lmdb` is not a distributed dataset, the implementation should be limited to small and medium size datasets. An implementation using Spark DataFrames will be added in future which will mitigate these issues.

Cloud Object storage nodes differ from a traditional file systems. Files should be uploaded into `Containers` which will host the files as `objects`. Hence, if we want to host `mnist_train_lmdb` and `mnist_test_lmdb` files in a cloud object storage node, we need to first create a container, say named MNISTlmdb, and upload both the folders to the container. These folders will be objects of the container.

We can access the objects by using this format:  
`swift://<container-name>.PROVIDER/<object-name>`
`swift://MNISTlmdb.chameleoncloud/mnist_train_lmdb`

The following steps should result in a working environment which can fetch datasets stored in Swift or S3 while training automatically. For simplicity, the wiki is separated into sections. The majority of the wiki's content is the same as GetStarted_yarn wiki, with two enhanced sections, Sections II and III. Section II installs Hadoop 2.7.1 and Spark 2.0.0 and adds necessary jar files into hadoop classpath. Section III tests OpenStack Swift integration with Hadoop and Spark before building CaffeOnSpark.


### SECTION I: Setup CaffeOnSpark files.
1) Clone CaffeOnSpark code.
```
git clone https://github.com/yahoo/CaffeOnSpark.git --recursive
export CAFFE_ON_SPARK=$(pwd)/CaffeOnSpark
```

2) Install caffe prerequists per [http://caffe.berkeleyvision.org/installation.html](http://caffe.berkeleyvision.org/installation.html)  

3) Create a CaffeOnSpark/caffe-public/Makefile.config
```
pushd ${CAFFE_ON_SPARK}/caffe-public/
cp Makefile.config.example Makefile.config
echo "INCLUDE_DIRS += ${JAVA_HOME}/include" >> Makefile.config
popd
```
Uncomment settings as needed:
```
CPU_ONLY := 1  #if you have CPU
USE_CUDNN := 1 #if you want to use CUDNN
```  

### Section II: Setup Hadoop and Spark.
4) Update to Hadoop version 2.7.1 and Spark version 2.0.0. Update Hadoop Classpath to include `hadoop-openstack-2.7.1.jar` file.
```
$CAFFE_ON_SPARK/scripts/scripts_object_storage/openstack_swift/local-setup-hadoop.sh
export HADOOP_HOME=$(pwd)/hadoop-2.7.1
export YARN_CONF_DIR=${HADOOP_HOME}/etc/hadoop
export HADOOP_CLASSPATH=${HADOOP_HOME}/share/hadoop/tools/lib/*
$CAFFE_ON_SPARK/scripts/scripts_object_storage/openstack_swift/local-setup-spark.sh
export SPARK_HOME=$(pwd)/spark-2.0.0-bin-hadoop2.7
```  
If you cannot ssh to localhost without a passphrase, execute the following commands:
```
ssh-keygen -t dsa -P '' -f ~/.ssh/id_dsa
cat ~/.ssh/id_dsa.pub >> ~/.ssh/authorized_keys
chmod 0600 ~/.ssh/authorized_keys
```

We will now configure Hadoop, Spark to communicate with the Object Storage node. After verifying, we will build  CaffeOnSpark with necessary dependencies.  

5) Copy new configuration template and update `$HADOOP_HOME/etc/hadoop/core-site.xml`.  
```
sudo cp $CAFFE_ON_SPARK/scripts/scripts_object_storage/openstack_swift/core-site.xml $HADOOP_HOME/etc/hadoop/
```
All fields mentioned in `$HADOOP_HOME/etc/hadoop/core-site.xml` must be updated.
Use the Spark Documentation mentioned below as an added reference. Also, please make sure to use this method with caution as it may expose your personal credentials.

>[Spark Documentation: ](http://spark.apache.org/docs/latest/storage-openstack-swift.html)Notice that fs.swift.service.PROVIDER.tenant, fs.swift.service.PROVIDER.username, fs.swift.service.PROVIDER.password contains sensitive information and keeping them in core-site.xml is not always a good approach. We suggest to keep those parameters in core-site.xml for testing purposes when running Spark via spark-shell. For job submissions they should be provided via sparkContext.hadoopConfiguration.  

>Hint: In core-site.xml, PROVIDER can be any name.  

6) Copy the `core-site.xml` file from hadoop to Spark's config folder `$SPARK_HOME/conf/`.
```
sudo cp $CAFFE_ON_SPARK/scripts/scripts_object_storage/openstack_swift/core-site.xml $SPARK_HOME/conf/
```  

### SECTION III: Test OpenStack Swift integration with Hadoop and Spark
7) Test Hadoop and Swift integration with OpenStack Swift.
Assuming that there is an object named `imagenet_label.txt` in a container called `testcontainer` and the PROVIDER name is set as `chameleoncloud`, do the following to check the working of hadoop and spark.
```
hadoop fs -ls swift://testcontainer.chameleoncloud/imagenet_label.txt
```
Output should look like:
```
-rw-rw-rw-   1     741401 2016-10-08 22:18 swift://testcontainer.chameleoncloud/imagenet_label.txt
```
Next for spark, in `spark-shell`:
```
scala> val data = sc.textFile("swift://testcontainer.chameleoncloud/imagenet_label.txt")
data: org.apache.spark.rdd.RDD[String] = swift://testcontainer.chameleoncloud/imagenet_label.txt MapPartitionsRDD[1] at textFile at <console>:24

scala> data.count()
res1: Long = 21842
```
> If you run into some errors, use `HADOOP_ROOT_LOGGER=DEBUG,console` to get verbose output from hadoop commands.
For example, 
```
HADOOP_ROOT_LOGGER=DEBUG,console hadoop fs -ls swift://testcontainer.chameleoncloud/imagenet_label.txt
```
> Please ask a question in the CaffeOnSpark Google Group rather than raising an issue in GitHub. Above steps are enough to get OpenStack Swift configured with both Hadoop and Spark. Further issues will be dependent on users system config, correctness of OpenStack user parameters in core-site.xml etc.

### SECTION IV: Build CaffeOnSpark.
8) Rebuild CaffeOnSpark with added dependency.
```
sudo apt-get install maven
pushd ${CAFFE_ON_SPARK}
make build object_storage=1
popd
export LD_LIBRARY_PATH=${CAFFE_ON_SPARK}/caffe-public/distribute/lib:${CAFFE_ON_SPARK}/caffe-distri/distribute/lib
export LD_LIBRARY_PATH=${LD_LIBRARY_PATH}:/usr/local/cuda-7.0/lib64:/usr/local/mkl/lib/intel64/
```

9) Start YARN cluster
```
${HADOOP_HOME}/bin/hdfs namenode -format
${HADOOP_HOME}/sbin/start-dfs.sh
${HADOOP_HOME}/sbin/start-yarn.sh
```
### Section V: Test CaffeOnSpark.

10) Adjust `${CAFFE_ON_SPARK}/data/lenet_memory_solver.prototxt` 
```
solver_mode: CPU #GPU if you use GPU nodes
```

11) Update `${CAFFE_ON_SPARK}/data/lenet_memory_train_test.prototxt`.
```
source: "file:/Users/mridul/bigml/demodl/mnist_train_lmdb"
```
```
source: "file:/Users/mridul/bigml/demodl/mnist_test_lmdb/"
```
to this format: `swift://<container_name>.PROVIDER/<dataset_object>`.

For example, assuming that you already uploaded a container named `MNISTlmdb` with objects `mnist_train_lmdb` and `mnist_test_lmdb` and the provider name is set as `chameleoncloud`, for example:
```
source: "swift://MNISTlmdb.chameleoncloud/mnist_train_lmdb"
```
```
source: "swift://MNISTlmdb.chameleoncloud/mnist_test_lmdb"
```

12) Train a DNN network using CaffeOnSpark with 2 Spark executors with Ethernet connection. If you have Infiniband interface, please use "-connection infiniband" instead.
```
export SPARK_WORKER_INSTANCES=2 
export DEVICES=1
hadoop fs -rm -f hdfs:///mnist.model
hadoop fs -rm -r -f hdfs:///mnist_features_result
spark-submit --master yarn --deploy-mode cluster \
    --num-executors ${SPARK_WORKER_INSTANCES} \
    --files ${CAFFE_ON_SPARK}/data/lenet_memory_solver.prototxt,${CAFFE_ON_SPARK}/data/lenet_memory_train_test.prototxt \
    --conf spark.driver.extraLibraryPath="${LD_LIBRARY_PATH}" \
    --conf spark.executorEnv.LD_LIBRARY_PATH="${LD_LIBRARY_PATH}" \
    --class com.yahoo.ml.caffe.CaffeOnSpark  \
    ${CAFFE_ON_SPARK}/caffe-grid/target/caffe-grid-0.1-SNAPSHOT-jar-with-dependencies.jar \
        -train \
        -features accuracy,loss -label label \
        -conf lenet_memory_solver.prototxt \
        -devices ${DEVICES} \
    -connection ethernet \
        -model hdfs:///mnist.model \
        -output hdfs:///mnist_features_result
hadoop fs -ls hdfs:///mnist.model
hadoop fs -cat hdfs:///mnist_features_result/*
```
The training will produce a model and various snapshots. Interval of each snapshot depends on the value set in `lenet_memory_solver.prototxt`.

```
-rw-r--r--   3 root supergroup    1725052 2016-02-20 00:57 /mnist_lenet.model
-rw-r--r--   3 root supergroup    1725052 2016-02-20 00:57 /mnist_lenet_iter_10000.caffemodel
-rw-r--r--   3 root supergroup    1724462 2016-02-20 00:57 /mnist_lenet_iter_10000.solverstate
-rw-r--r--   3 root supergroup    1725052 2016-02-20 00:56 /mnist_lenet_iter_5000.caffemodel
-rw-r--r--   3 root supergroup    1724461 2016-02-20 00:56 /mnist_lenet_iter_5000.solverstate
```
The feature result file should look like:
```
{"SampleID":"00009597","accuracy":[1.0],"loss":[0.028171852],"label":[2.0]}
{"SampleID":"00009598","accuracy":[1.0],"loss":[0.028171852],"label":[6.0]}
{"SampleID":"00009599","accuracy":[1.0],"loss":[0.028171852],"label":[1.0]}
{"SampleID":"00009600","accuracy":[0.97],"loss":[0.0677709],"label":[5.0]}
{"SampleID":"00009601","accuracy":[0.97],"loss":[0.0677709],"label":[0.0]}
{"SampleID":"00009602","accuracy":[0.97],"loss":[0.0677709],"label":[1.0]}
{"SampleID":"00009603","accuracy":[0.97],"loss":[0.0677709],"label":[2.0]}
{"SampleID":"00009604","accuracy":[0.97],"loss":[0.0677709],"label":[3.0]}
{"SampleID":"00009605","accuracy":[0.97],"loss":[0.0677709],"label":[4.0]}
```

You could run a similar steps for cifar10 datasets. Make sure that you have CIFAR dataset uploaded in Swift and that you have updated both `${CAFFE_ON_SPARK}/data/cifar10_quick_solver.prototxt` and `${CAFFE_ON_SPARK}/data/cifar10_quick_train_test.prototxt` just like before.

```
export SPARK_WORKER_INSTANCES=2 
export DEVICES=1
hadoop fs -rm -f hdfs:///cifar10.model.h5
hadoop fs -rm -r -f hdfs:///cifar10_features_result
spark-submit --master yarn --deploy-mode cluster \
    --num-executors ${SPARK_WORKER_INSTANCES} \
    --files ${CAFFE_ON_SPARK}/data/cifar10_quick_solver.prototxt,${CAFFE_ON_SPARK}/data/cifar10_quick_train_test.prototxt,${CAFFE_ON_SPARK}/data/mean.binaryproto \
    --conf spark.driver.extraLibraryPath="${LD_LIBRARY_PATH}" \
    --conf spark.executorEnv.LD_LIBRARY_PATH="${LD_LIBRARY_PATH}" \
    --class com.yahoo.ml.caffe.CaffeOnSpark  \
    ${CAFFE_ON_SPARK}/caffe-grid/target/caffe-grid-0.1-SNAPSHOT-jar-with-dependencies.jar \
        -train \
        -features accuracy,loss -label label \
        -conf cifar10_quick_solver.prototxt \
        -devices ${DEVICES} \
    -connection ethernet \
        -model hdfs:///cifar10.model.h5 \
        -output hdfs:///cifar10_features_result
hadoop fs -ls hdfs:///cifar10.model.h5
hadoop fs -cat hdfs:///cifar10_features_result/*
```

