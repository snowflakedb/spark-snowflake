#!/bin/bash
#
# Push the Spark Connector to the public maven repository
# This script needs to be executed by snowflake jenkins job
#

if [ -z "$GPG_KEY_ID" ]; then
  echo "[ERROR] Key Id not specified!"
  exit 1
fi

if [ -z "$GPG_KEY_PASSPHRASE" ]; then
  echo "[ERROR] GPG passphrase is not specified for $GPG_KEY_ID!"
  exit 1
fi

if [ -z "$GPG_PRIVATE_KEY" ]; then
  echo "[ERROR] GPG private key file is not specified!"
  exit 1
fi

if [ -z "$SONATYPE_USER" ]; then
  echo "[ERROR] Jenkins sonatype user is not specified!"
  exit 1
fi

if [ -z "$SONATYPE_PASSWORD" ]; then
  echo "[ERROR] Jenkins sonatype pwd is not specified!"
  exit 1
fi

if [ -z "$PUBLISH_S3_URL" ]; then
  echo "[ERROR] 'PUBLISH_S3_URL' is not specified!"
  exit 1
fi

if [ -z "$PUBLISH" ]; then
  echo "[ERROR] 'PUBLISH' is not specified!"
  exit 1
fi

if [ -z "$GITHUB_TAG_1" ]; then
  echo "[ERROR] 'GITHUB_TAG_1' is not specified!"
  exit 1
fi

mkdir -p ~/.ivy2

STR=$'host=central.sonatype.com
user='$SONATYPE_USER$'
password='$SONATYPE_PASSWORD$''

echo "$STR" > ~/.ivy2/.credentials

# import private key first
if [ ! -z "$GPG_PRIVATE_KEY" ] && [ -f "$GPG_PRIVATE_KEY" ]; then
  # First check if already imported private key
  if ! gpg --list-secret-key | grep "$GPG_KEY_ID"; then
    gpg --allow-secret-key-import --import "$GPG_PRIVATE_KEY"
  fi
fi

which sbt
if [ $? -ne 0 ]
then
   pushd ..
   echo "sbt is not installed, download the latest sbt 1 for test and build"
   curl -L -o sbt-1.11.4.zip https://github.com/sbt/sbt/releases/download/v1.11.4/sbt-1.11.4.zip
   unzip sbt-1.11.4.zip
   PATH=$PWD/sbt/bin:$PATH
   popd
else
   echo "use system installed sbt"
fi
which sbt
sbt version

# Spark versions to cross-build
SPARK_VERSIONS="3.5.0 4.0.0 4.1.0 4.2.0"

echo publishing from tag $GITHUB_TAG_1...
git checkout tags/$GITHUB_TAG_1

if [ "$PUBLISH" = true ]; then
  for spark_version in $SPARK_VERSIONS; do
    echo "Publishing for Spark $spark_version..."
    # Clean prior iteration's staging so sonaUpload bundles only the current sparkVersion.
    rm -rf target/sona-staging target/sonatype-staging ~/.ivy2/local/net.snowflake/spark-snowflake*
    # Spark 3.x cross-builds Scala 2.12 + 2.13, so use + to publish both.
    # Spark 4.x is Scala 2.13 only (crossScalaVersions is empty), where +publishSigned
    # iterates over nothing and stages no artifacts (empty bundle); publish the single
    # default Scala version without +.
    if [[ "$spark_version" == 3.* ]]; then
      sbt -DsparkVersion=$spark_version +publishSigned sonaUpload sonaRelease
    else
      sbt -DsparkVersion=$spark_version publishSigned sonaUpload sonaRelease
    fi
  done
else
  for spark_version in $SPARK_VERSIONS; do
    echo "Publishing locally for Spark $spark_version to $PUBLISH_S3_URL..."
    rm -rf ~/.ivy2/local/
    sbt -DsparkVersion=$spark_version +publishLocalSigned
    aws s3 cp ~/.ivy2/local ${PUBLISH_S3_URL}/${GITHUB_TAG_1}/ --recursive
  done
fi
