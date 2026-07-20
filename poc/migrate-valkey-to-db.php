<?php
require '/data/vendor/autoload.php';
$redis = new Predis\Client(['host'=>'key_value_store','port'=>6379,'database'=>(int)($argv[1]??1)]);
$pdo = new PDO('mysql:host=database;port=3306;dbname=eu-docker','spryker','secret',[PDO::ATTR_ERRMODE=>PDO::ERRMODE_EXCEPTION]);
$pdo->exec("CREATE TABLE IF NOT EXISTS spy_kv_storage (kv_key VARBINARY(255) NOT NULL, kv_value LONGBLOB NOT NULL, expire_at INT NULL, PRIMARY KEY(kv_key)) ENGINE=MyISAM DEFAULT CHARSET=binary");
$pdo->exec("TRUNCATE spy_kv_storage");
$ins = $pdo->prepare("INSERT INTO spy_kv_storage (kv_key,kv_value) VALUES (?,?) ON DUPLICATE KEY UPDATE kv_value=VALUES(kv_value)");
$cursor=0;$n=0;
do{
  $res=$redis->scan($cursor,['count'=>1000]); $cursor=(int)$res[0]; $keys=$res[1];
  if($keys){ $vals=$redis->mget($keys); foreach($keys as $i=>$k){ $ins->execute([$k,$vals[$i]??'']); $n++; } }
}while($cursor!=0);
echo "migrated=$n db_rows=".$pdo->query("SELECT COUNT(*) FROM spy_kv_storage")->fetchColumn()."\n";
