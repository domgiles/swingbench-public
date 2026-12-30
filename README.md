# Swingbench Public Repository
This repository serves as a public location to share the public aspects of swingbench. It will act as a location to download the latest version of the code and a place to raise issues.

If you encounter a problem please create a new issue. in the menu above describing the problem in as much details as possible. Important information includes

* Swingbench version number
* Platform (Mac, Windows, Linux)
* JDK Version (including whether it's OpenJDK or Oracle JDK)
* what you were trying to do
* debug information (collected with the command line option "-debug")
* Screenshots only where necessary, Please don't screenshot an error, just copy the text and send this. 

I will also host the latest build of the code at this location as well as the source code for the transactions used in the benchmarks.

For problems please raise an issue on this website (In the menu at the top of this page).

### Swingbench 3.0
Swingbench 3.0 is the [latest build](https://github.com/domgiles/swingbench-public/releases/tag/latest). To get it simply download the swingbench zip file listed under "Assets". It's rebuilt whenever the code changes. I'm keeping 2.8 as the production release for the moment, whilst a few more of you have a chance to try 3.0 out. You can get that from the [downloads page](https://www.dominicgiles.com/downloads/) on my website. You'll need Java 17 or later for both of them, and an Oracle Database (19c, 21c or 26ai).

![Swingbench](img/swingbench-3-window.png)

Quite a lot has changed. These are the highlights, with a link to the guide for each of them
* **[A new look](https://www.dominicgiles.com/swingbench/window/)** : All of the settings are in one place on the left, and what's happening is on the right. You can change the number of users and the think times whilst it's running. The [web console](https://www.dominicgiles.com/swingbench/web-console/) has the same layout
* **[New wizards](https://www.dominicgiles.com/swingbench/install-wizards/)** : They check that you've got the privileges and the space before they create anything, and you can watch the schema being built
* **[Comparing runs](https://www.dominicgiles.com/swingbench/history/)** : Open any previous run or compare up to six of them side by side
* **[Repeatable workloads](https://www.dominicgiles.com/swingbench/repeatable-workloads/)** : Give it a seed and every user runs the same transactions with the same values each time
* **[Paced runs](https://www.dominicgiles.com/swingbench/paced-runs/)** : Ask for 500 transactions a second and that's what it'll try and give you
* **[A new coordinator](https://www.dominicgiles.com/swingbench/coordinator/)** : Run a load from several machines, and let it start them all for you over ssh
* **[The statement builder](https://www.dominicgiles.com/swingbench/statement-builder/)** : A much simpler way of building a workload from your own SQL
* **[TPC-C in the database](https://www.dominicgiles.com/swingbench/tpc-c/)** : A PL/SQL version of the TPC-C like benchmark, along with a number of fixes to the original
* **[AI assistants](https://www.dominicgiles.com/swingbench/ai-assistants/)** : Ask Claude, or something similar, to build a schema, run a benchmark and tell you what it found

**NOTE:** Some of the fixes in 3.0 affect the results, so be careful when comparing it with anything that went before it. My advice is to create the schemas again with the new wizards and run your tests again to get a new baseline. There's more on the reasons why [here](https://www.dominicgiles.com/swingbench/2026/12/29/Swingbench-3-0.html#before-you-compare-it-with-your-old-numbers).

### Installation

To install Swingbench all you need to do is **ensure you have Java 17 (or later) jdk or runtime in your executable path**, and then unzip the swingbench zip file. Then change into the bin/winbin directory and run the files from there.
```shell script
java -version
unzip swingbench*.zip
cd swingbench/bin
```
On Microsoft Windows you can unzip it from Explorer and use the winbin directory instead.

If you're moving from an earlier version unzip the new one into a different directory, rather than over the top of the old one. 

### Setting Up
Before you can run a test/benchmark you need to create a schema and install a set of sample data. This is done via the wizards that are installed in the bin directory. They can be run in command line or graphical modes. These are the ones to choose from.
* oewizard : Installs a simple order entry schema that is used to create a heavy write workload
* oewizardcc : Installs a version of the order entry schema that is partitioned by country code. Ideally suited for a sharded database. There isn't a Windows script for this one at the moment
* shwizard : Installs a simple star schema that is used to create a analytics workload
* jsonwizard : Installs a simple JSON set of collections that are used to create a JSON CRUD workload
* jsonsocialwizard : Installs a slightly more sophisticated JSON schema that is used to create a JSON CRUD workload. This benchmark includes support for JSON Duality Views.
* moviewizard : Installs a series of tables that models an on-line movie store. It features a mix of rich data types with a mixed workload
* tpcdswizard : Installs a TPC-DS like schema that is used to create a complex analytics workload
* tpchwizard : Installs a TPC-H like schema that is used to create a medium complexity analytics workload
* tpccwizard : Installs a TPC-C like schema that is used to create a heavy transactional workload

To run any of the wizards either double click on the one of the wizards described above if you are running on a GUI with a file manager. Or run it from the command line with
```shell script
./oewizard
```   
Or on Windows from the winbin directory
```cmd
oewizard.bat
```
![Loading the data with oewizard](img/swingbench-3-wizard.png)

The wizard will walk you through the various options you can specify for the configuration of the database schema. Enabling you to define its size and what features of the Oracle Database you want to use or even how many threads you want to use in the data generation. Before it creates anything it checks that you have the privileges and the space that you need. It will then create the user, tables, logic and generate the data directly into the database, and you can watch it as it goes. After it completes generating the data it will then index and analyse the tables. Its final step will be to validate the schema to ensure everything has been created correctly. If it hasn't it might be possible to use the ```sbutil``` command line tool to rebuild certain aspects, such as the indexes or stored procedures.

You can also run the wizards from the command line in a non interactive mode where you specify all of the options. For example
```shell script
./oewizard -cl -create -cs //localhost/PDB1 -u soe -p soepassword -scale 50 -tc 32 -dba "sys as sysdba" -dbap welcome1 -ts +DATA
```
The command above will run a wizard in command line mode setting username, password, connectstring, a scale of 50 (50GB), using 32 threads also setting the dba username, password and tablespace. For command line generation you will be expected to specify all of the parameters needed on the command line.

For a complete list of all of the many possible command line parameters for the wizards run the following command
```shell script
./oewizard -h
```
### Running a workload
After building a schema you should be in a position to run a workload against it. This is done by running the workload generator with one of four front ends.

* **swingbench** : Is a graphically rich frontend that enables you to modify all of the parameters as well as run and monitor the workloads.
* **minibench** : Is a simpler frontend that enables you to run workloads and monitor but parameters must be set in the command line or by editing the config file.
* **charbench** : Is a command line only tool where all of the parameters are set on the command line and metrics like latency and throughput are written to standard out or a file.
* **sbweb** : Is a html frontend that enables you to modify all of the parameters as well as run and monitor the workloads. It runs off its own webserver (Jetty). At the moment there's only a script to start it on Linux and Mac

To start one of them simply run a command like the following
```shell script
./swingbench -c ../configs/SOE_Server_Side_V2.xml
``` 

This will launch swingbench in graphical mode using the config file for the Order Entry workload. Unless additional command line pararmeters are specified swingbench will use the parameters held in the configuration file. If you don't specify a configuration file from the command line swingbench will ask you for one. Note for minibench and charbench you must supply a configuration file or you'll receive an error. Swingbench allows you to specify more complex command line options. For instance the command line below will launch swingbench overriding the connectstring, username, password, user connections, think time and the location and size of the window.
```shell script
./swingbench -c ../configs/SOE_Server_Side_V2.xml -u soe -p soe -cs //localhost/orderentry -min 0 -max 10 -intermin 200 -intermax 500 -dim 1024,768 -pos 100,100 
```
Similarly if you are using charbench you use the command line parameters to configure a run. The command line below will run charbench and output useful metrics similar to the way vmstat runs
```shell script
./charbench -c ../configs/SOE_Server_Side_V2.xml -u soe -p soe -uc 16 -cs //localhost/orderentry -intermin 20 -intermax 60 -rt 0:0.40 -v users,tpm,tps,errs,vresp
Swingbench
Author  :  	 Dominic Giles
Version :  	 3.0.0.2477

Results will be written to results.xml
Expected Benchmark Runtime is set to 40 seconds.

Time      Users       TPM      TPS     Errors   NCR    UCD    BP     OP     PO     BO     SQ     WQ     WA
13:36:32  [0/16]      0        0       0        0      0      0      0      0      0      0      0      0
13:36:33  [16/16]     245      245     0        6      3      3      8      5      4      0      0      0
13:36:34  [16/16]     590      345     0        4      2      2      6      4      3      0      0      0
13:36:35  [16/16]     938      348     0        4      2      2      6      3      3      0      0      0
13:36:36  [16/16]     1283     345     0        4      2      2      6      4      3      0      0      0
13:36:37  [16/16]     1631     348     0        4      2      2      6      4      3      0      0      0
...
```
charbench has similar parameters to swingbench but with a few additions. Like swingbench to get a comprehensive list use the following command.
```shell script
./charbench -h
```
When a run finishes swingbench shows you the results in the "Results" tab, and you can save them as XML from there. By default charbench will output the results to a file called results.xml. You can change the location of the results file in charbench with the ```-r``` command line parameter.

**NOTE:** charbench uses colour output to make it easier to highlight errors and parse the output. It can be disabled with the ```-nc``` command line option. 

You can launch the web front end by using the command
```shell
./sbweb
```
By default it will run off port ```8080``` but you have the option to change it at launch by simply specifying the port number. See the help definition below.
```shell
./sbweb --help
Usage: WebServer [port] [--config <file>] [--debug]
  port               Port to listen on (default 8080)
  --config, -c FILE  Preload this configuration XML into memory for editing/starting
  --debug            Enable verbose (FINE) logging to stdout
```
Open a browser and visit ```http://localhost:8080``` to access the web front end. You should see the following

![Web Front End Screenshot](img/swingbench-3-web-console.png)

Before running a workload press "Open" and pick one of the config files. You can then change any of the settings in the same way as you would in swingbench. If you want to keep your changes press "Save".

Then press "Start run". You can change the users and think times as it runs, and when it's finished you'll see the results. These have also been stored in the database. The "History" tab lists all of the previous runs and clicking on any one of them will show you its results.

**NOTE:** There isn't a login on the web front end. So only run it on a network you trust or go through an ssh tunnel.

### Comparing Runs
The "History" tab in both swingbench and the web front end lists every run stored in the schema you're connected to. It doesn't matter which of the front ends they came from. Tick between two and six runs and press "Compare".

![Comparing three Order Entry runs](img/swingbench-3-compare.png)

The oldest run is used as the baseline and everything else is measured against it. There's more on this in [Past runs and comparisons](https://www.dominicgiles.com/swingbench/history/).

### Formatting the Results File
Whilst XML is simple to parse by a computer it is not necessarily ideal for humans. In the bin/winbin directory you'll find three utilities that will convert XML files or the JSON held in the database into text, pdfs or csv files. These utilities are called ```results2pdf```, ```results2text``` and ```compareresults2pdf```.
* **results2pdf** - Takes a single results file and converts it into a pdf version. With the results being presented in tables and graphs. It works with a single XML file rather than the runs in the database.
* **results2text** - Takes a single or multiple results file or ids from results stored in the database and converts them into a series of text tables. If multiple results are given (file or database) they are compared with one another
* **compareresults2pdf** - Takes a single or multiple results file or ids from results stored in the database and converts them into series of tables and graphs. If multiple results are given (file or database) they are compared with one another
To list previous workloads held in the database use a command similar to  
```shell script
./compareresults2pdf -u soe -p soe -cs //localhost/soe --list

== Available Runs ==
+----+---------------------+-------------------------------------------------------------------------+
| ID | Recording Time      | Recording Name                                                          |
+----+---------------------+-------------------------------------------------------------------------+
| 22 | 2026-12-29 12:52:28 | Order Entry benchmark using clientside jdbc - Swingbench GUI            |
| 21 | 2026-12-29 12:50:17 | Order Entry benchmark using clientside jdbc - Swingbench GUI            |
| 3  | 2026-12-28 13:13:23 | Order Entry benchmark using serverside plsql Version 2 - Charbench      |
| 2  | 2026-12-28 12:01:02 | Order Entry benchmark using serverside plsql Version 2 - Swingbench GUI |
+----+---------------------+-------------------------------------------------------------------------+
```
To compare previous runs run a command similar to  
```shell script
./compareresults2pdf -u soe -p soe -cs //localhost/soe --ids 2,3
PDF written to: /home/oracle/swingbench/bin/results_comparison.pdf
```
Or if you want to generate a pdf report of comparison of results files run a command like 
```shell script
./compareresults2pdf -f results27102024.xml,results27102025.xml,results27102026.xml
PDF written to: /home/oracle/swingbench/bin/results_comparison.pdf
```
To generate text output you can run a similar command to
```shell
./results2text -f results27102024.xml,results27102025.xml,results27102026.xml

== Overview ==
+----------------+--------------------------+--------------------------+--------------------------+
| Metric         | results27102026.xml (-)  | results27102025.xml (-)  | results27102024.xml (-)  |
+----------------+--------------------------+--------------------------+--------------------------+
| Recording Name | "Order Entry (PLSQL) V2" | "Order Entry (PLSQL) V2" | "Order Entry (PLSQL) V2" |
| Avg TPS        | 1904.5                   | 1920.6                   | 1604.8                   |
| Total Txns     | 38089                    | 38411                    | 32095                    |
| Failed Txns    | 0                        | 0                        | 0                        |
| Run Time       | 0:00:20                  | 0:00:20                  | 0:00:20                  |
| Users          | 120                      | 160                      | 160                      |
| Time Of Run    | 31 Oct 2025, 15:27:29    | 31 Oct 2025, 15:26:45    | 31 Oct 2025, 15:24:56    |
+----------------+--------------------------+--------------------------+--------------------------+

== DML Totals ==
+--------------------+---------------------+---------------------+---------------------+
| DML Metric         | results27102026.xml | results27102025.xml | results27102024.xml |
+--------------------+---------------------+---------------------+---------------------+
| SelectStatements   | 157702              | 158989              | 133047              |
```

I've also included a python script in the utils directory. The choice of python was simply to simplify the modification of the script by a user to control what is rendered. The script that is shipped will pull out the key metrics as well as the displaying the average,10th,50th and 90th percentile... If multiple result files are supplied the script will display them next to one another. If you use the ```-c``` or ```--csv``` option it will output in comma separated format making it easier to load into excel or Google Sheets. It needs the ```prettytable``` module, which you can install with pip.
```shell script
python parse_results.py -r ../bin/results.xml ../bin/results00001.xml 
+-------------------------------------------+--------------------------+--------------------------+
| Attribute                                 |       results.xml        |     results00001.xml     |
+-------------------------------------------+--------------------------+--------------------------+
| Benchmark Name                            | "Order Entry (PLSQL) V2" | "Order Entry (PLSQL) V2" |
| Connect String                            |     //localhost/soe      |     //localhost/soe      |
| Time of run                               |   03-Oct-2020 16:49:11   |   03-Oct-2020 18:09:28   |
| Minimum Inter TX Think Time               |            0             |            0             |
| Maximum Inter TX Think Time               |            0             |            0             |
| Maximum Intra TX Think Time               |            0             |            0             |
| Maximum Intra TX Think Time               |            0             |            0             |
| No of Users                               |            4             |            4             |
| Total Run Time                            |         0:10:00          |         0:10:00          |
| Average Tx/Sec                            |          394.55          |          502.04          |
| Maximum Tx/Min                            |          30302           |          35015           |
| Total Completed Transactions              |          236727          |          301222          |
|                                           |                          |                          |
| Average Transaction Response Time         |                          |                          |
| Order Products                            |          16.78           |          12.82           |
| Warehouse Activity Query                  |           6.99           |           7.24           |
| Customer Registration                     |           9.39           |           7.16           |
| Update Customer Details                   |           3.83           |           3.21           |
| Sales Rep Query                           |           4.11           |           3.12           |
| Warehouse Query                           |           3.94           |           3.48           |
| Browse Products                           |           8.89           |           7.12           |
| Browse Orders                             |           6.32           |           5.29           |
| Process Orders                            |           7.37           |           5.87           |
|                                           |                          |                          |
| 10th Percentile Transaction Response Time |                          |                          |
| Order Products                            |           8.00           |           7.00           |
| Warehouse Activity Query                  |           3.00           |           4.00           |
| Customer Registration                     |           5.00           |           4.00           |
| Update Customer Details                   |           2.00           |           2.00           |
| Sales Rep Query                           |           1.00           |           1.00           |
| Warehouse Query                           |           2.00           |           2.00           |
| Browse Products                           |           3.00           |           3.00           |
| Browse Orders                             |           2.00           |           2.00           |
| Process Orders                            |           4.00           |           3.00           |

```
### Analyzing the results with SQL

**NOTE :** You can also open and compare previous runs from the "History" tab (see above).

Starting with the April 2025 release every execution of swingbench/charbench/minibench stores the results in the Oracle Database as a JSON document in a table called ```BENCHMARK_RESULTS```. These results can be trivially queried using SQL and via Oracle's support for dot notation. You will need an Oracle Database 19c or higher version for this functionality to work.
For example after running the SOE benchmark you can query the ```BENCHMARK_RESULTS``` table with a piece of SQL similar to the following
```sql
select *
from BENCHMARK_RESULTS
```
You should see something similar to
```
   ID RECORDING_TIME                  RECORDING_NAME                          RESULTS_JSON
_____ _______________________________ _______________________________________ ______________________
   61 14-APR-25 17.05.59.237226000    "Order Entry (PLSQL) V2" - Charbench    {"Results":{"xmlns":"http://www.dominicgiles.co....
   62 14-APR-25 17.07.03.775729000    "Order Entry (PLSQL) V2" - Charbench    {"Results":{"xmlns":"http://www.dominicgiles.co....
   63 14-APR-25 17.16.22.020068000    "Order Entry (PLSQL) V2" - Charbench    {"Results":{"xmlns":"http://www.dominicgiles.co....
```
Whilst this is useful we can use SQL support for JSON dot notation to look at the results in a little more detail..
```sql
select id,
       RECORDING_TIME,
       br.RESULTS_JSON.Results.Overview.AverageTransactionsPerSecond
from BENCHMARK_RESULTS br;
```
The dot notation syntax enables us to navigate through the hierarchy of the JSON document. In this instance we are using to retrieve the average transactions per second as shown in the snippet of the json document.
```json
{
  "Results": {
    "xmlns": "http://www.dominicgiles.com/swingbench/results",
    "Overview": {
      "Comment": "Simple Order Entry benchmark using client side jdbc calls",
      "TotalLogonTime": "0:00:00",
      "TotalRunTime": "1:00:00",
      "TotalCompletedTransactions": "145018",
      "TotalFailedTransactions": "0",
      "BenchmarkName": "Order Entry (jdbc)",
      "AverageTransactionsPerSecond": "40.28",
      "TimeOfRun": "8 Apr 2025, 12:21:19",
      "MaximumTransactionRate": "3674"
    },
```
Using a similar approach we can compare the difference in performance between each run.
```sql
select br.id,
       br.RECORDING_TIME,
    json_value(br.RESULTS_JSON, '$.Results.Overview.AverageTransactionsPerSecond' RETURNING NUMBER) AS AverageTPS,
       ROUND(
               (
                   json_value(br.RESULTS_JSON, '$.Results.Overview.AverageTransactionsPerSecond' RETURNING NUMBER) -
                   LAG(json_value(br.RESULTS_JSON, '$.Results.Overview.AverageTransactionsPerSecond' RETURNING NUMBER), 1)
                       OVER (ORDER BY RECORDING_TIME)
                   ) /
               NULLIF(
                       LAG(json_value(br.RESULTS_JSON, '$.Results.Overview.AverageTransactionsPerSecond' RETURNING NUMBER), 1)
                       OVER (ORDER BY RECORDING_TIME), 0
               ) *
               100, 2
       ) "Percentage Difference from Previous"
from BENCHMARK_RESULTS br
```
Which gives us the following.
```
   ID RECORDING_TIME                     AVERAGETPS    Percentage Difference from Previous 
_____ _______________________________ _____________ ______________________________________ 
   86 15-APR-25 13.36.03.438917000           183.27                                        
   87 15-APR-25 13.36.41.229173000           284.13                                  55.03 
   88 15-APR-25 13.37.37.215548000            656.6                                 131.09
```
The use of JSON documents stored in the database adds a huge amount of flexibility to analyzing the results of benchmark runs without the need to parse XML or JSON files. 

### Fixing problems with sbutil

**NOTE :** sbutil can validate all of the schemas, but it can only duplicate the data in the SOE and SH ones.

It is possible that you may run into problems during the creation of the schema for any number of reasons i.e. run out of space, not enough temp space to create indexes etc. Since the creation of a schema using the wizards can take a long time I've created a utility ```sbutil``` to solve many of the common issues as well as provide a tool to change the shape of the created schema by increasing its size, enabling compression or even partitioning the data. SBUtil is located in the bin directory. The following command validates a newly created schema
```shell script
./sbutil -soe -cs //localhost/soe -u soe -p soe -val
There appears to be an issue with the current Order Entry Schema. Please see below.
--------------------------------------------------
|Object Type    |     Valid|   Invalid|   Missing|
--------------------------------------------------
|Table          |        10|         0|         0|
|Index          |        26|         0|         0|
|Sequence       |         5|         0|         0|
|View           |         2|         0|         0|
|Code           |         0|         1|         0|
--------------------------------------------------
List of missing or invalid objects. 
Invalid Code : ORDERENTRY, 
```
This shows that there is a problem with the ```ORDERENTRY``` package. Instead of running a whole build again we could simply ask ```sbutil``` to reload the package.
```shell script
$> ./sbutil -soe -cs //localhost/soe -u soe -p soe -code
Reloading PL/SQL Packages
Reloaded PL/SQL Package. Completed in : 0:00:00.273
$> ./sbutil -soe -cs //localhost/soe -u soe -p soe -val
The Order Entry Schema appears to be valid.
--------------------------------------------------
|Object Type    |     Valid|   Invalid|   Missing|
--------------------------------------------------
|Table          |        10|         0|         0|
|Index          |        26|         0|         0|
|Sequence       |         5|         0|         0|
|View           |         2|         0|         0|
|Code           |         1|         0|         0|
--------------------------------------------------
```
You can also use the sbutil script to show the contents of a schema i.e.
```shell script
./sbutil -soe -cs //localhost/soe -u soe -p soe -tables
Order Entry Schemas Tables
+----------------------+-----------+--------+---------+-------------+--------------+
| Table Name           | Rows      | Blocks | Size    | Compressed? | Partitioned? |
+----------------------+-----------+--------+---------+-------------+--------------+
| ORDER_ITEMS          | 3,571,439 | 33,181 | 266.0MB | Disabled    | No           |
| INVENTORIES          | 900,508   | 22,343 | 176.0MB | Disabled    | No           |
| ORDERS               | 773,799   | 13,291 | 105.0MB | Disabled    | No           |
| CUSTOMERS            | 522,909   | 10,103 | 80.0MB  | Disabled    | No           |
| ADDRESSES            | 750,000   | 8,446  | 70.0MB  | Disabled    | No           |
| CARD_DETAILS         | 750,000   | 5,920  | 48.0MB  | Disabled    | No           |
| LOGON                | 1,191,492 | 4,030  | 34.0MB  | Disabled    | No           |
...
```
For a full break down of the possible commands use the ```-h``` command line option.
