set -e
workspace=$1

artifactBucket=''
aws s3 cp s3://$artifactBucket/utilities.zip .
unzip utilities.zip
cp utilities.zip src/
cd src
echo "unziping"
unzip utilities.zip
cd -

rm utilities.zip src/utilities.zip
echo $pwd
environment=$(cat $1/version.json | jq -r '.environment')
echo $env
python3 deploy.py --workspace $1 --environment $env
rm -rf utils*






