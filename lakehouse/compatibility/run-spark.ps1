param(
    [Parameter(Mandatory=$true)][string]$RuntimeName,
    [Parameter(Mandatory=$true)][string]$RunId,
    [Parameter(Mandatory=$true)][string]$MetastoreUri,
    [ValidateSet('initial','update','repeat','compact','finish')][string]$Phase='initial',
    [string]$CacheVolume='tracelake-hive-probe-ivy-20261203',
    [string]$MinioContainer='tracelake-minio-1'
)
$ErrorActionPreference='Stop'
$branch=git -C "$PSScriptRoot/../.." branch --show-current
if ($branch -ne 'feat/lakehouse-hive-sync') { throw 'Run only in the Hive Sync feature worktree' }
$sparkPath=(Resolve-Path "$PSScriptRoot/../../spark").Path
$minio=docker inspect $MinioContainer | ConvertFrom-Json
if ($LASTEXITCODE -ne 0) { throw 'Cannot inspect MinIO runtime' }
$run=@('run','-d','--pull=never','--name',$RuntimeName,'--network','tracelake','--memory','2500m',
       '-e','PYTHONPATH=/opt/tracelake/spark','-e','S3_ENDPOINT=http://minio:9000',
       '-e',"LAKEHOUSE_RUN_ID=$RunId",'-e',"HIVE_METASTORE_URI=$MetastoreUri",
       '--mount',"type=bind,source=$sparkPath,target=/opt/tracelake/spark,readonly",
       '--mount',"type=volume,source=$CacheVolume,target=/tmp/.ivy2")
foreach($entry in $minio[0].Config.Env) {
    if($entry -match '^MINIO_ROOT_(USER|PASSWORD)=') { $run+=@('-e',$entry) }
}
$run+=@('--entrypoint','/opt/spark/bin/spark-submit','tracelake-spark:3.5.5',
        '--master','local[2]','--driver-memory','1g','--packages',
        'org.apache.hudi:hudi-spark3.5-bundle_2.12:1.0.2,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5,org.apache.hadoop:hadoop-aws:3.3.4',
        '--conf','spark.jars.ivy=/tmp/.ivy2','/opt/tracelake/spark/tests/lakehouse_integration.py',$Phase)
& docker @run
if ($LASTEXITCODE -ne 0) { throw 'Could not start isolated integration runtime' }
