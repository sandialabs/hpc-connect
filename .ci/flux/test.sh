BRANCH_NAME=$1

flux resource list

# Install necessary dependencies
sudo apt-get update -y
sudo apt-get upgrade -y
sudo apt-get install -y python3-pip python3-venv libjson-glib-dev 

# Install hpc-connect and canary into a venv that can see the container's system Flux bindings
python3 -m venv --system-site-packages canary
source canary/bin/activate
git clone --depth 1 https://github.com/sandialabs/canary canary-src
python3 -m pip install ./canary-src
python3 -m pip install --no-deps "hpc-connect@git+https://git@github.com/sandialabs/hpc-connect@$BRANCH_NAME"
canary fetch examples

# Some of these need the Flux bindings, so the unit-tests job skips them
python3 -m pip install pytest
python3 -m pytest -p no:cacheprovider hpc-connect-tests/flux_*.py || exit 1

echo " "
echo " "
echo " "
echo " "
echo "----------------------------------------------------"
echo "Starting Flux tests..."
echo " "
echo " "
echo " "

echo "------------------------Test 1----------------------"
echo " "
# Test 1
exit_code=0
canary -d run --show-excluded-tests -w -b scheduler=flux:py ./examples || exit_code=$?
python3 canary-src/.ci/assert_example_results.py || {
  cat .canary/cache/canary-hpc/batches/*/resource_pool.json || true
  cat .canary/cache/canary-hpc/batches/*/canary-out.txt || true
  cat TestResults/basic/second/second/canary-out.txt || true
  cat TestResults/basic/second/second/canary-err.txt || true
  exit 1
}

echo " "
echo "------------------------Test 2----------------------"
echo " "
# Test 2
# Without this, a run that fails before it starts is checked against Test 1's results.
rm -rf .canary
exit_code=0
canary -d run --show-excluded-tests -w -b scheduler=flux:sh -b spec=count:3,nodes:any ./examples || exit_code=$?
python3 canary-src/.ci/assert_example_results.py || {
  cat .canary/cache/canary-hpc/batches/*/resource_pool.json || true
  cat .canary/cache/canary-hpc/batches/*/canary-out.txt || true
  cat TestResults/basic/second/second/canary-out.txt || true
  cat TestResults/basic/second/second/canary-err.txt || true
  exit 1
}

echo " "
echo " "
echo "----------------------- Done! ----------------------"
