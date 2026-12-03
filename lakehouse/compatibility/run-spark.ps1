param(
    [Parameter(Mandatory=$true)][string]$RuntimeName,
    [Parameter(Mandatory=$true)][string]$RunId,
    [ValidateSet('initial','update','repeat','compact','finish')][string]$Phase='initial',
    [string]$EnvFile='.env',
    [string]$ProjectName='tracelake-lakehouse',
    [string]$CacheVolume=''
)
$ErrorActionPreference='Stop'
$repo=(Resolve-Path "$PSScriptRoot/../..").Path
if (-not [IO.Path]::IsPathRooted($EnvFile)) { $EnvFile=Join-Path $repo $EnvFile }
$envPath=(Resolve-Path $EnvFile).Path
$compose=@('compose','--env-file',$envPath,'-f',"$repo/lakehouse/compose.hive3.yml",'-p',$ProjectName)
$run=@('run','--no-deps','--pull','never','-d','--name',$RuntimeName,
       '--entrypoint','/opt/spark/bin/spark-submit',
       '-e',"LAKEHOUSE_RUN_ID=$RunId",'-e','HIVE_METASTORE_URI=thrift://lakehouse-metastore:9083')
if ($CacheVolume) { $run+=@('-v',"${CacheVolume}:/tmp/.ivy2") }
$run+=@('spark','--master','local[2]','--driver-memory','1g','--packages',
        'org.apache.hudi:hudi-spark3.5-bundle_2.12:1.0.2,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5,org.apache.hadoop:hadoop-aws:3.3.4',
        '--conf','spark.jars.ivy=/tmp/.ivy2','/opt/tracelake/spark/tests/lakehouse_integration.py',$Phase)
& docker @compose @run
if ($LASTEXITCODE -ne 0) { throw 'Could not start isolated integration runtime' }
