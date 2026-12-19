##
## Provider Definition
##
provider "aws" {
  region = var.aws_region
  # null credentials fall back to the default chain (AWS_PROFILE, SSO, environment, instance role)
  access_key = var.aws_access_key
  secret_key = var.aws_secret_key
  token = var.aws_session_token
  default_tags {
    tags = var.aws_tags
  }
}

data "aws_vpc" "main" {
  id = var.aws_vpc_id
}

data "aws_subnet" "main" {
  id = var.aws_subnet_id
}

resource "aws_key_pair" "key" {
  public_key = "ssh-rsa ${var.aws_ssh_public_key == "" ? "AAAAB3NzaC1yc2EAAAADAQABAAABAQC0eX0fhy3WTIHF13DuSTHBFjLzKRssFRrW6e2B+/9Oh2Ua/zsEoIeLyX5YtPAqeR22DVJBA+sOvKMQnenAVUa0XG7y6rzEPgugqWNv6NVsFgbgHMfWpRYcuPuOo42T0AQD/9rLViyAzy6lRDid3gpN3PkSBhDLGPEZYs9Lzucawm2FZV92/9u5CxgvRZBAAIrWtgHwGpos3mVuisNxHjH3uEv0B43NzN5hJfBYiEyHhwi2eyjTuDFvVQ8rywcrDZ+aR2BTRX+roR7eVq7isjyOq41qy+pRsRLl8/9ULA6HvDYyozN+jCd5xhFJHTMG1IInapIUcRewtqzsgA9XggyT" : var.aws_ssh_public_key}"
}

# A new bucket unless aws_s3_bucket_name names an existing one; in an existing bucket everything goes under
# the sparkling-water/ prefix.
locals {
  sw_bucket = var.aws_s3_bucket_name == "" ? aws_s3_bucket.sw_bucket[0].bucket : var.aws_s3_bucket_name
  sw_prefix = var.aws_s3_bucket_name == "" ? "" : "sparkling-water/"
  sw_s3_base = "s3://${local.sw_bucket}/${local.sw_prefix}"
}

resource "aws_s3_bucket" "sw_bucket" {
  count = var.aws_s3_bucket_name == "" ? 1 : 0
  force_destroy = true
  tags = {
    Name        = "SparklingWaterDeploymentBucket"
  }
}

resource "aws_s3_object" "install_pysparkling" {
  bucket = local.sw_bucket
  key = "${local.sw_prefix}install_sw.sh"
  content = <<EOF

#!/bin/bash
set -x -e

sudo python3 -m pip install -U requests
sudo python3 -m pip install -U tabulate
sudo python3 -m pip install -U six
sudo python3 -m pip install -U scikit-learn

mkdir -p /home/hadoop/h2o
cd /home/hadoop/h2o

SW_PACKAGE_URL="${var.sw_package_url == "" ? "https://s3.amazonaws.com/h2o-release/sparkling-water/spark-SUBST_SPARK_MAJOR_VERSION/SUBST_S3_PATH${var.sw_version}/sparkling-water-${var.sw_version}.zip" : var.sw_package_url}"
case "$SW_PACKAGE_URL" in
  s3://*) aws s3 cp "$SW_PACKAGE_URL" sparkling-water-${var.sw_version}.zip ;;
  *) wget -O sparkling-water-${var.sw_version}.zip "$SW_PACKAGE_URL" ;;
esac

unzip -o sparkling-water-${var.sw_version}.zip 1> /dev/null & wait

PYSPARKLING_ZIP=$(find /home/hadoop/h2o/ -name h2o_pysparkling_*.zip)
sudo python3 -m pip install $PYSPARKLING_ZIP

export MASTER="yarn-client"
EOF
}

resource "aws_s3_object" "juputer_init_script" {
  bucket = local.sw_bucket
  key    = "${local.sw_prefix}setup_jupyter.sh"
  content = <<EOF

  #!/bin/bash
  set -x -e

  IS_MASTER=false
  if [ -f /mnt/var/lib/info/instance.json ]
  then
   IS_MASTER=`cat /mnt/var/lib/info/instance.json | grep "isMaster" | cut -f2 -d: | tr -d " "`
  fi

  if [ "$IS_MASTER" = true ]; then
   sudo docker exec jupyterhub useradd -m -s /bin/bash -N $1
   sudo docker exec jupyterhub bash -c "echo $1:$(date +%s | sha256sum | base64 | head -c 32) | chpasswd"
   ADMIN_TOKEN=$(sudo docker exec jupyterhub /opt/conda/bin/jupyterhub token jovyan | tail -1)
   curl -XPOST --silent -k https://$(hostname):9443/hub/api/users/$1 -H "Authorization: token $ADMIN_TOKEN" | jq .
   curl -XPOST --silent -k https://$(hostname):9443/hub/api/users/$1/server -H "Authorization: token $ADMIN_TOKEN"
   echo $ADMIN_TOKEN | aws s3 cp - ${local.sw_s3_base}user.token --content-type "text/plain"

    PYSPARKLING_ZIP=$(find /home/hadoop/h2o/ -name h2o_pysparkling_*.zip)
    SPARKLING_WATER_JAR=$(find /home/hadoop/h2o/ -name sparkling-water-assembly_*-all.jar)
    # Disable Dynamic Allocation
    sudo -E sh -c "echo spark.dynamicAllocation.enabled false >> /etc/spark/conf/spark-defaults.conf"
    sudo -E sh -c "echo spark.jars   $SPARKLING_WATER_JAR >> /etc/spark/conf/spark-defaults.conf"
    sudo -E sh -c "echo spark.submit.pyFiles  $PYSPARKLING_ZIP >> /etc/spark/conf/spark-defaults.conf"
    sudo cp $SPARKLING_WATER_JAR /usr/lib/spark/jars/
  fi

EOF
}

data "aws_s3_object" "user_token" {
  bucket = local.sw_bucket
  key    = "${local.sw_prefix}user.token"
  depends_on = [aws_emr_cluster.sparkling-water-cluster]
}

resource "aws_emr_cluster" "sparkling-water-cluster" {
  name = "Sparkling-Water"
  release_label = var.aws_emr_version
  log_uri = "${local.sw_s3_base}logs/"
  applications = [
    "Spark",
    "Hadoop",
    "JupyterHub"]

  ec2_attributes {
    subnet_id = data.aws_subnet.main.id
    key_name = aws_key_pair.key.key_name
    emr_managed_master_security_group = var.emr_managed_master_security_group_id
    emr_managed_slave_security_group = var.emr_managed_slave_security_group_id
    instance_profile = var.emr_ec2_instance_profile_arn
  }

  master_instance_group {
    instance_type = var.aws_instance_type
    ebs_config {
      size = 32
      type = "gp3"
      volumes_per_instance = 2
    }
  }

  core_instance_group {
    instance_type = var.aws_instance_type
    instance_count = var.aws_core_instance_count
    ebs_config {
      size = 32
      type = "gp3"
      volumes_per_instance = 2
    }
  }

  tags = {
    name = "SparklingWater"
  }

  bootstrap_action {
    path = "${local.sw_s3_base}install_sw.sh"
    name = "Custom action"
  }

  step {
    action_on_failure = "TERMINATE_CLUSTER"
    name   = "Set up Jupyter and Spark Env"

    hadoop_jar_step {
      jar  = format("s3://%s.elasticmapreduce/libs/script-runner/script-runner.jar", var.aws_region)
      args = ["${local.sw_s3_base}setup_jupyter.sh", "${var.jupyter_name}"]
    }
  }

  configurations_json = <<EOF
  [
    {
      "Classification": "hadoop-env",
      "Configurations": [
        {
          "Classification": "export",
          "Properties": {
            "JAVA_HOME": "/usr/lib/jvm/java-1.8.0"
          }
        }
      ],
      "Properties": {}
    },
    {
      "Classification": "spark-env",
      "Configurations": [
        {
          "Classification": "export",
          "Properties": {
            "JAVA_HOME": "/usr/lib/jvm/java-1.8.0"
          }
        }
      ],
      "Properties": {}
    },
    {
      "Classification": "spark-defaults",
      "Properties": {
        "spark.executorEnv.JAVA_HOME": "/usr/lib/jvm/java-1.8.0",
        "spark.yarn.appMasterEnv.JAVA_HOME": "/usr/lib/jvm/java-1.8.0"
      }
    }
  ]
EOF
  provisioner "local-exec" {
    command = "sleep 60"
  }
  service_role = var.emr_role_arn
}
