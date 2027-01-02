# Install necessary dependencies
set -x
echo " "
echo "Setting up the pbs tests for branch $BRANCH_NAME"
whoami
echo "HOME: $HOME"
echo "USER: $USER"
export PATH=/opt/pbs/bin:/opt/pbs/sbin:$PATH
export CONDA_PLUGINS_AUTO_ACCEPT_TOS=yes
echo " "

#sed -i 's/mirrorlist/#mirrorlist/g' /etc/yum.repos.d/CentOS-*
#sed -i 's|#baseurl=http://mirror.centos.org|baseurl=http://vault.centos.org|g' /etc/yum.repos.d/CentOS-*

#yum update -y
#yum upgrade -y
#yum install -y curl openssl-devlel bzip2-devel libffi-devel
MINICONDA=Miniconda3-py313_25.5.1-1-Linux-x86_64.sh
curl -sSL https://repo.anaconda.com/miniconda/$MINICONDA -o miniconda.sh
bash miniconda.sh -bfp $HOME/miniconda
rm -rf miniconda.sh
export PATH="$HOME/miniconda/bin:$PATH"
source $HOME/miniconda/bin/activate

conda init --all
conda install git
conda create --name canary python=3.11
conda activate canary

qmgr -c "create node pbs" || true
qmgr -c "set node pbs queue=workq" || true
qmgr -c "set server acl_roots=root"
# PBS keeps the exit status of finished jobs only with job history enabled
qmgr -c "set server job_history_enable=true"

# Install canary
python3 -m venv canary
source canary/bin/activate
git clone --depth 1 https://github.com/sandialabs/canary canary-src
python3 -m pip install ./canary-src
python3 -m pip install --no-deps "hpc-connect@git+https://git@github.com/sandialabs/hpc-connect@$BRANCH_NAME"
canary fetch examples

python3 /tmp/testing/check_job_status.py pbs || exit 1

echo " "
echo " "
echo " "
echo " "
echo "----------------------------------------------------"
echo "Starting PBS tests..."
echo " "
echo " "
echo " "

echo "------------------------Test 1----------------------"
echo " "
# Test 1
exit_code=0
canary -d run --show-excluded-tests -w -b scheduler=pbs ./examples || exit_code=$?
python3 canary-src/.ci/assert_example_results.py || {
  cat .canary/config || true
  cat .canary/cache/canary-hpc/*/*/resource_pool.json || true
  cat .canary/cache/canary-hpc/*/*/canary-out.txt || true
  exit 1
}

echo " "
echo "------------------------Test 2----------------------"
echo " "
# Test 2
# Without this, a run that fails before it starts is checked against Test 1's results.
rm -rf .canary
exit_code=0
canary -d run --show-excluded-tests -w -b scheduler=pbs -b spec=count:3 ./examples || exit_code=$?
python3 canary-src/.ci/assert_example_results.py || {
  cat .canary/config || true
  cat .canary/cache/canary-hpc/*/*/resource_pool.json || true
  cat .canary/cache/canary-hpc/*/*/canary-out.txt || true
  exit 1
}

echo " "
echo " "
echo "----------------------- Done! ----------------------"
# Artifacts
canary report junit create -o $CI_PROJECT_DIR/junit.xml || true
canary report cdash create -d $CI_PROJECT_DIR/xml || true
