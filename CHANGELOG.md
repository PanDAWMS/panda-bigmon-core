# CHANGELOG

<!-- version list -->

## v1.5.12 (2026-12-18)

### Bug Fixes

- Decrease task chunk size and add new pattern to replace
  ([`8e91162`](https://github.com/PanDAWMS/panda-bigmon-core/commit/8e91162973703d8a3daa9986d22d762a30076fbd))

- Remove slowtasks from caching tmp
  ([`85c24ef`](https://github.com/PanDAWMS/panda-bigmon-core/commit/85c24efeb1af3f75c9f25a1a98d475f69f0cfb04))


## v1.5.11 (2026-12-16)

### Bug Fixes

- Use statechangetime in a query to jobsarchived table in errorscat
  ([`4b91b1c`](https://github.com/PanDAWMS/panda-bigmon-core/commit/4b91b1cfa5d3d48858e992d7b658db2f49ec9491))


## v1.5.10 (2026-12-14)

### Bug Fixes

- Art subresult parsing
  ([`0b16e08`](https://github.com/PanDAWMS/panda-bigmon-core/commit/0b16e0840ca24c1cd6778937e5e64d7a04cb090f))


## v1.5.9 (2026-12-10)

### Bug Fixes

- Art change subresult json column clob to fit bigger dict
  ([`517dddb`](https://github.com/PanDAWMS/panda-bigmon-core/commit/517dddbff04d5055f17626b4199394f8fded57c9))


## v1.5.8 (2026-12-07)

### Bug Fixes

- Add hard limit on how many tasks to query
  ([`509f36c`](https://github.com/PanDAWMS/panda-bigmon-core/commit/509f36c04aaf2eb029757b4fcb66c5cbd4fdfaed))


## v1.5.7 (2026-12-07)

### Bug Fixes

- Do not create session on login page & clean up
  ([`cbb0bbe`](https://github.com/PanDAWMS/panda-bigmon-core/commit/cbb0bbe9450b572d8f92fc3cc7be01b7c0150577))


## v1.5.6 (2026-12-04)

### Bug Fixes

- Protection against task.errordiag is None
  ([`8c5adf4`](https://github.com/PanDAWMS/panda-bigmon-core/commit/8c5adf4d61fe1b18ef32d078397f9a2e7c03c8b2))

- Protection against task.errordiag is None
  ([`afda53b`](https://github.com/PanDAWMS/panda-bigmon-core/commit/afda53bb1d6cfa1f774f8f3a6538c5ff73857121))


## v1.5.5 (2026-12-04)

### Bug Fixes

- Error scat matrix polishing
  ([`4b506d0`](https://github.com/PanDAWMS/panda-bigmon-core/commit/4b506d0a98c9311fd7a634b401b8986742aa19fe))

- Protection against task.errordiag is None
  ([`5db07c3`](https://github.com/PanDAWMS/panda-bigmon-core/commit/5db07c3b5d2fd78a683e51fd23bee686a1922db7))


## v1.5.4 (2026-12-03)

### Bug Fixes

- Make coreTypes query work on PostgreSQL
  ([`ce6607b`](https://github.com/PanDAWMS/panda-bigmon-core/commit/ce6607bd30b98bfb3e247242f95a6d86183b37c8))


## v1.5.3 (2026-12-02)

### Bug Fixes

- Servicemonitoring add error ratio and decrease threshold for request count
  ([`6208d0f`](https://github.com/PanDAWMS/panda-bigmon-core/commit/6208d0f79e70a16c1b176d9600b3eeddc0c78b14))


## v1.5.2 (2026-11-26)

### Bug Fixes

- [art] show tasks with unregistered tests even if 0 tests registered
  ([`db0caf3`](https://github.com/PanDAWMS/panda-bigmon-core/commit/db0caf3e282c1c91dd3736b0308c0346eaf6531d))


## v1.5.1 (2026-11-26)

### Bug Fixes

- [art] show tasks with unregistered tests even if 0 tests registered
  ([`e38ab9a`](https://github.com/PanDAWMS/panda-bigmon-core/commit/e38ab9a989e789b7c306afb75011dff2e4c105af))


## v1.5.0 (2026-11-26)

### Bug Fixes

- Reject static/media on django level
  ([`8d8bd16`](https://github.com/PanDAWMS/panda-bigmon-core/commit/8d8bd1664b821f4f543289faad6171acfc4a2ada))

### Features

- Add task command log to task page
  ([`d0bda58`](https://github.com/PanDAWMS/panda-bigmon-core/commit/d0bda581ab605ca5ccb23a53b6e523892a6e596a))


## v1.4.0 (2026-11-25)

### Bug Fixes

- Back to alma from cern registry in dockerfile
  ([`5040656`](https://github.com/PanDAWMS/panda-bigmon-core/commit/50406565e827ce44d3a76f9eb740d72212a27ddd))

- Fix reading schedresource json table
  ([`ffa7cf6`](https://github.com/PanDAWMS/panda-bigmon-core/commit/ffa7cf64418ee9cf1aa873d3f731f4dcddfdada8))

- Handle two accounts with the same username
  ([`d7986bb`](https://github.com/PanDAWMS/panda-bigmon-core/commit/d7986bb38fd18255978df011b15901ee6f11c2fe))

- Handle two accounts with the same username
  ([`34b8e35`](https://github.com/PanDAWMS/panda-bigmon-core/commit/34b8e359561acb16e3f93b08c9126514faef9aca))

- Remove userid header from response before return to the client browser
  ([`3c8cc6d`](https://github.com/PanDAWMS/panda-bigmon-core/commit/3c8cc6dba9d2a637edb0955680be968393faec8d))

- Update dockerfile and close port 80 in apache conf
  ([`e4c2515`](https://github.com/PanDAWMS/panda-bigmon-core/commit/e4c251536f0c45e5d18a8904bfd338beee27adb3))

### Features

- Replace statpixel with saving user_id and response status to all requests table
  ([`d0b675c`](https://github.com/PanDAWMS/panda-bigmon-core/commit/d0b675c1fb0414da14f7b39aae2707d272d8eb01))


## v1.3.2 (2026-11-24)

### Bug Fixes

- Mutable default argument and broken __rmul__/__imul__ in GlobalShares
  ([`ef7720b`](https://github.com/PanDAWMS/panda-bigmon-core/commit/ef7720b5d6fab44c8770d299797aa82d279c66ac))

- Remove unused get_hc_tests view
  ([`cb75e91`](https://github.com/PanDAWMS/panda-bigmon-core/commit/cb75e91f0ac758ee4b8a5cad89805880570e0f1d))

- Support new pilottimings with 6 numbers
  ([`d9da5de`](https://github.com/PanDAWMS/panda-bigmon-core/commit/d9da5dedf532c3f9a7443f809f3da7f335db8486))


## v1.3.1 (2026-11-20)

### Bug Fixes

- Get jobs in batches for mybigpanda page to decrease memory usage
  ([`31ee87a`](https://github.com/PanDAWMS/panda-bigmon-core/commit/31ee87aa8bec6ca178a47ac171fcdeb8c33360c2))


## v1.3.0 (2026-11-19)

### Bug Fixes

- Fix tests set up class
  ([`a445a9f`](https://github.com/PanDAWMS/panda-bigmon-core/commit/a445a9fc5b4e7d74e58c411635e307088219ddd5))

### Features

- Finish closing unauthenticated access to all API endpoints
  ([`17dba48`](https://github.com/PanDAWMS/panda-bigmon-core/commit/17dba486d2fc74b0ce33a58d7990d8cfa75f18bc))


## v1.2.12 (2026-11-18)

### Bug Fixes

- Memory issues in slowtasks view
  ([`c3e10f3`](https://github.com/PanDAWMS/panda-bigmon-core/commit/c3e10f380e41297215f40ea07db24ac75f710cf4))


## v1.2.11 (2026-11-16)

### Bug Fixes

- Add logging of request headers for art register and upload views
  ([`c1b56a6`](https://github.com/PanDAWMS/panda-bigmon-core/commit/c1b56a60ccf7a6efb22a4926cd690cea1a1be7b2))

- Lowercase email got from auth backends
  ([`273b90a`](https://github.com/PanDAWMS/panda-bigmon-core/commit/273b90a13cf3ee4d97976c8297c1685693e4b572))


## v1.2.10 (2026-11-04)

### Bug Fixes

- Correct FROm casing typo in ObsoletedTasksReport SQL
  ([`779cd0e`](https://github.com/PanDAWMS/panda-bigmon-core/commit/779cd0e34239e008517f2d75809cb93dabff9b05))


## v1.2.9 (2026-11-03)

### Bug Fixes

- Add alias to raw SQL query
  ([`2d4e15c`](https://github.com/PanDAWMS/panda-bigmon-core/commit/2d4e15c8c2996c30f85e37d1efaeba3083b04d04))

- Add missing alias to FROM-subqueries in globalshares views
  ([`3ff1d6d`](https://github.com/PanDAWMS/panda-bigmon-core/commit/3ff1d6d6d6117617454d35379037c9960243cd5a))


## v1.2.8 (2026-11-02)

### Bug Fixes

- Correct SELEECT typo in get_dataset_locality's raw SQL
  ([`43a8f42`](https://github.com/PanDAWMS/panda-bigmon-core/commit/43a8f428718c40c21c4935ee34842b4fabb77bb0))


## v1.2.7 (2026-10-27)

### Bug Fixes

- Correct typos in comments, docstrings, log messages, and UI text
  ([`44c7814`](https://github.com/PanDAWMS/panda-bigmon-core/commit/44c7814e2ea7a411133487cc6aee892c812b2bc3))

- Remove unused imports
  ([`769147b`](https://github.com/PanDAWMS/panda-bigmon-core/commit/769147bbc55483bf12ea6bc38cc0fe001d69d939))


## v1.2.6 (2026-10-22)

### Bug Fixes

- [ATLINFR-6239] link to gitlab for art tests
  ([`06ae6d5`](https://github.com/PanDAWMS/panda-bigmon-core/commit/06ae6d5ada31f75e37c3f6fb2e43e65f2a8c8269))

- Filtering by resourcetype param
  ([`10a922a`](https://github.com/PanDAWMS/panda-bigmon-core/commit/10a922afc08a5f0cba3de5276a55b85bad8a055d))


## v1.2.5 (2026-10-21)

### Bug Fixes

- Art detecting tasks by list of nightly tags
  ([`20a1a03`](https://github.com/PanDAWMS/panda-bigmon-core/commit/20a1a0385d0fea8b835d024e969b76495c7662f9))

- Regenerate expired token in user profile view
  ([`08c2054`](https://github.com/PanDAWMS/panda-bigmon-core/commit/08c2054dc6d51c9e56d523b963ec1ac613135659))

- Support of both | and , in request params
  ([`ee5c3a4`](https://github.com/PanDAWMS/panda-bigmon-core/commit/ee5c3a46249aee01ca7e3f543b96c42c6370018a))

### Documentation

- Add examples of API use in python
  ([`10ca1f4`](https://github.com/PanDAWMS/panda-bigmon-core/commit/10ca1f4edc50db64e403f52d1ee65f4db54e4988))


## v1.2.4 (2026-10-19)

### Bug Fixes

- [ATLASPANDA-1609] memory consumption warning to support per core from CRIC PQ
  ([`2b30567`](https://github.com/PanDAWMS/panda-bigmon-core/commit/2b305675cc1c4ea88023a48aa8cc047cbfe4dd6e))

- Add tasks with unregistered tests
  ([`cabb826`](https://github.com/PanDAWMS/panda-bigmon-core/commit/cabb8266fa1f4c692ea1d62a9202fce391f91f86))

- Art unregistered tests polished
  ([`f0269aa`](https://github.com/PanDAWMS/panda-bigmon-core/commit/f0269aab014e29679d83c3352c77ba30e0426975))

### Documentation

- Added perf test
  ([`84e6d48`](https://github.com/PanDAWMS/panda-bigmon-core/commit/84e6d48a6a522974b618b0f706d1c52c3ac20ef9))


## v1.2.3 (2026-10-05)

### Bug Fixes

- Generate new token if user is authenticated with session cookie
  ([`739ec89`](https://github.com/PanDAWMS/panda-bigmon-core/commit/739ec8977585e53f4f00dd6222dbbc960d2e8d7b))


## v1.2.2 (2026-10-01)

### Bug Fixes

- Protect task_summary_dict against empty task name
  ([`3cc017d`](https://github.com/PanDAWMS/panda-bigmon-core/commit/3cc017d64e201b9c97b7c72cc5d2b99453d0019f))


## v1.2.1 (2026-10-01)

### Bug Fixes

- Guard WORKLOAD_ID access against an empty workflow progress DataFrame.
  ([#691](https://github.com/PanDAWMS/panda-bigmon-core/pull/691),
  [`ae4ba73`](https://github.com/PanDAWMS/panda-bigmon-core/commit/ae4ba7358a9a5f5ca22a048db0a30c172dbbff51))


## v1.2.0 (2026-10-01)

### Bug Fixes

- Allow grafana img open as it is for main page
  ([`0a11c6d`](https://github.com/PanDAWMS/panda-bigmon-core/commit/0a11c6d1f0c61e5720e9050860ddd8673eeb6108))

- Typo
  ([`ea56368`](https://github.com/PanDAWMS/panda-bigmon-core/commit/ea5636855afc899a7bbdb65477631115b1e1e5b8))

### Features

- Replace auth decorators for not popular api endpoints
  ([`a92e220`](https://github.com/PanDAWMS/panda-bigmon-core/commit/a92e2204a87850304a0f59666c30fa3d2602b7cd))


## v1.1.17 (2026-09-30)

### Bug Fixes

- Protect against CRIC queues with corecount=0
  ([#689](https://github.com/PanDAWMS/panda-bigmon-core/pull/689),
  [`e2b971c`](https://github.com/PanDAWMS/panda-bigmon-core/commit/e2b971c0339748e3351d427b68557169d3161979))


## v1.1.16 (2026-09-29)

### Bug Fixes

- Counting total number of jobs/tasks in parallel thread
  ([`42a8dfc`](https://github.com/PanDAWMS/panda-bigmon-core/commit/42a8dfcf44eeafb096cf9ee099f2aa7348fac36b))


## v1.1.15 (2026-09-28)

### Bug Fixes

- Protection against np.float on frontend side
  ([`6a99ee2`](https://github.com/PanDAWMS/panda-bigmon-core/commit/6a99ee2a9fefb4d9a9a5021f1b17e1d947a7fa6a))


## v1.1.14 (2026-09-14)

### Bug Fixes

- Art link to eos
  ([`0fb8dfb`](https://github.com/PanDAWMS/panda-bigmon-core/commit/0fb8dfb6efb2a0b582b8519a836d34a1890a9825))


## v1.1.13 (2026-09-04)

### Bug Fixes

- Make tlast and tfirst timezone naive for comparisons
  ([`47dacae`](https://github.com/PanDAWMS/panda-bigmon-core/commit/47dacae64796f839eb7222513605eb6e9adabef1))


## v1.1.12 (2026-09-03)

### Bug Fixes

- Pass real task.prodsourcelabel in link path to job list
  ([`407b1bf`](https://github.com/PanDAWMS/panda-bigmon-core/commit/407b1bf713e427a955bf0ee9be2ffa77d1551284))

### Documentation

- Update README.md
  ([`81c1679`](https://github.com/PanDAWMS/panda-bigmon-core/commit/81c1679fe75ae4815fafe85ce07d0c9a14b7e49e))


## v1.1.11 (2026-09-02)

### Bug Fixes

- Token expires key missing
  ([`40efa63`](https://github.com/PanDAWMS/panda-bigmon-core/commit/40efa63647750256cf72cbdbfaeccb12fd5d470a))


## v1.1.10 (2026-09-01)

### Bug Fixes

- Cachecontroller for rated tasks report
  ([`59f4c17`](https://github.com/PanDAWMS/panda-bigmon-core/commit/59f4c176ac8a2c31c5017ba59ed136e730fcf308))

- Link to EOS for art tests
  ([`054edbc`](https://github.com/PanDAWMS/panda-bigmon-core/commit/054edbc74460ab9af305b10f69d97e2163367af1))

- Open all logs for a job
  ([`8d54243`](https://github.com/PanDAWMS/panda-bigmon-core/commit/8d542436fcfda2602aa3927e12b22b623f0b53d9))

- Release github action
  ([`2ec50df`](https://github.com/PanDAWMS/panda-bigmon-core/commit/2ec50dffbbe96455b332cff74e175fa850c3371d))


## v1.1.9 (2026-08-25)

### Bug Fixes

- Link to EOS for art tests + missing decorators
  ([`70ee17d`](https://github.com/PanDAWMS/panda-bigmon-core/commit/70ee17ddf2060c4c48f57ca32d06f97f4342fdd3))


## v1.1.8 (2026-08-06)


## v1.1.7 (2026-07-10)

### Bug Fixes

- Return init to base class in cachecontroller
  ([`908c1e4`](https://github.com/PanDAWMS/panda-bigmon-core/commit/908c1e46b050c6f02c77faa9421262a1ada3ba4a))


## v1.1.6 (2026-07-10)

### Bug Fixes

- Add headers to requests from cachecontroller
  ([`ce40ffb`](https://github.com/PanDAWMS/panda-bigmon-core/commit/ce40ffb54f309d852ab2d3fccc29d91af0a70f4d))

- Getting staging progress from monit opensearch
  ([`690217b`](https://github.com/PanDAWMS/panda-bigmon-core/commit/690217bce1dc567e9c82622df881b5029f002787))

- Update auth decorators and remove common module
  ([`3f548ec`](https://github.com/PanDAWMS/panda-bigmon-core/commit/3f548eca91207d2afcfc000d7a028c23288781c6))


## v1.1.5 (2026-07-02)

### Bug Fixes

- ADCMONITOR-578 add top sites to error panel
  ([`af35644`](https://github.com/PanDAWMS/panda-bigmon-core/commit/af35644b4a3c95b1100f49a3ccfe0e0aa5441726))


## v1.1.4 (2026-06-25)

### Bug Fixes

- Add error message if query failed to idds workflows
  ([`3fe1b68`](https://github.com/PanDAWMS/panda-bigmon-core/commit/3fe1b68b384092c1d27562c8ff9855b61b2dbd07))

- Add link to job from filebrowser page
  ([`e79d8e2`](https://github.com/PanDAWMS/panda-bigmon-core/commit/e79d8e23a7b3e009b8b509b3bdbbe451eb354746))

- ATLASPANDA-1788 - add campaign column to workflows table and polishing
  ([`6316fd9`](https://github.com/PanDAWMS/panda-bigmon-core/commit/6316fd9882b8c4b45f6c94057500945ab84d7524))

- Mlflow move configuration to class init to avoid failures
  ([`638cc90`](https://github.com/PanDAWMS/panda-bigmon-core/commit/638cc90452b1250f4249f399002c9c4a36272624))


## v1.1.3 (2026-06-24)

### Bug Fixes

- ADCMONITOR-581 - json response with tasks
  ([`4a51ef7`](https://github.com/PanDAWMS/panda-bigmon-core/commit/4a51ef7d2d296db251837afd69fa6bd467d146e6))

- ATLASPANDA-1782 - add link to files for container
  ([`c8a456b`](https://github.com/PanDAWMS/panda-bigmon-core/commit/c8a456b7dba7a7cf883fda8f96cdefe2deb89ba4))


## v1.1.2 (2026-05-28)

### Bug Fixes

- Dependency conflict
  ([`5d18913`](https://github.com/PanDAWMS/panda-bigmon-core/commit/5d18913e8011f220da3156481cd322f123b68cb7))


## v1.1.1 (2026-05-28)

### Bug Fixes

- Dependency conflict
  ([`0038f7c`](https://github.com/PanDAWMS/panda-bigmon-core/commit/0038f7c3d304c33b0505841781574efe98d835ce))


## v1.1.0 (2026-05-28)

### Bug Fixes

- Add policy files to repo
  ([`a4fdc39`](https://github.com/PanDAWMS/panda-bigmon-core/commit/a4fdc39ddafaa9cdb18658e153c2843c6f255f05))

- Add policy files to repo
  ([`a52c166`](https://github.com/PanDAWMS/panda-bigmon-core/commit/a52c1668ff61f6271718254badc608df03c3e826))

- List all request meta to debug
  ([`1fb04bf`](https://github.com/PanDAWMS/panda-bigmon-core/commit/1fb04bf07d7e3f3d23038b4bc9468bf207d5b6e1))

- Migrate to panda_authz
  ([`76c0c73`](https://github.com/PanDAWMS/panda-bigmon-core/commit/76c0c7392e1e7883992bdbca68dc07b493ae1b66))

- Remove debug messages
  ([`fc41f94`](https://github.com/PanDAWMS/panda-bigmon-core/commit/fc41f94be799372b2dbe8cc261079292c41cfe4a))

- Use request.META instead of request.headers
  ([`c17fa4d`](https://github.com/PanDAWMS/panda-bigmon-core/commit/c17fa4de30252d39d4891f7945df61c15b33f769))

### Features

- [ATLASPANDA-1757] support oidc tokens for authN
  ([`14df7b7`](https://github.com/PanDAWMS/panda-bigmon-core/commit/14df7b7771cab5f0fa2d9e27d7cf55bb762cce47))

- [ATLASPANDA-1757] support oidc tokens for authN
  ([`67db42e`](https://github.com/PanDAWMS/panda-bigmon-core/commit/67db42ee23ea28adb9db207df95eec72a409f823))

- Start using panda-authz
  ([`58024e8`](https://github.com/PanDAWMS/panda-bigmon-core/commit/58024e825d2dc95dc1570e04d17e86292d58ac82))

- Start using panda-authz
  ([`9d74113`](https://github.com/PanDAWMS/panda-bigmon-core/commit/9d7411310859a67b6503a65ea92a0b0455b37bd5))


## v1.0.17 (2026-05-22)


## v1.0.16 (2026-05-18)

### Bug Fixes

- Hot fix (ADCMONITOR-574)
  ([`fdc130f`](https://github.com/PanDAWMS/panda-bigmon-core/commit/fdc130f9e6e2bd6725fe6cd35eac30128a7fed04))


## v1.0.15 (2026-05-12)

### Bug Fixes

- Hot fix (ADCMONITOR-574)
  ([`d1f367c`](https://github.com/PanDAWMS/panda-bigmon-core/commit/d1f367c92f27afcfa25b9545236ad5547869c8af))


## v1.0.14 (2026-05-11)

### Bug Fixes

- Add URL state updates for Data Carousel filters without page reload (ADCMONITOR-574)
  ([`123536a`](https://github.com/PanDAWMS/panda-bigmon-core/commit/123536a6ecf191c1af2d650cc6ea0833d3d932c4))


## v1.0.13 (2026-05-11)

### Bug Fixes

- Keep Tape Carousel selections in URL (ADCMONITOR-574)
  ([`7be2378`](https://github.com/PanDAWMS/panda-bigmon-core/commit/7be2378b5f01b975168de15f6d1bf258df8e7c89))


## v1.0.12 (2026-05-11)

### Bug Fixes

- [ATLASPANDA-1648] links to rucio ui in fileList view
  ([`043d265`](https://github.com/PanDAWMS/panda-bigmon-core/commit/043d26571d4c3c0cfab701ac1e4d1e05ea1db991))


## v1.0.11 (2026-05-08)

### Bug Fixes

- Reading X509_USER_PROXY from env vars for k8s deployment
  ([`5f6e2cb`](https://github.com/PanDAWMS/panda-bigmon-core/commit/5f6e2cb70399875c7a37f38a525bf53951f8470b))


## v1.0.10 (2026-05-08)

### Bug Fixes

- Main page hotfix
  ([`172503f`](https://github.com/PanDAWMS/panda-bigmon-core/commit/172503ffc5192213ca529cbe40e95ebe28f3641f))


## v1.0.9 (2026-05-07)

### Bug Fixes

- Move Grafana image URL encoding to /templatetags/common_tags.py
  ([`32a91b8`](https://github.com/PanDAWMS/panda-bigmon-core/commit/32a91b8830ebb6516b68b5d994fe5151a7d0224a))


## v1.0.8 (2026-05-07)

### Bug Fixes

- Update requirements.txt
  ([`655a990`](https://github.com/PanDAWMS/panda-bigmon-core/commit/655a9908a951153c9b25eb609105dc6fe07fa722))

### Build System

- **deps**: Bump mod-wsgi from 4.0.3 to 4.9.3
  ([`8f287f1`](https://github.com/PanDAWMS/panda-bigmon-core/commit/8f287f11888d6b223a8e39f75c0c08b94299bc09))


## v1.0.7 (2026-05-06)

### Bug Fixes

- Missing mod_wsgi for docker image
  ([`976437c`](https://github.com/PanDAWMS/panda-bigmon-core/commit/976437ca22ac5df146fcb5571b34fcc15c582e2a))


## v1.0.6 (2026-05-06)

### Bug Fixes

- Fix Grafana image caching and URL encoding
  ([`99c8881`](https://github.com/PanDAWMS/panda-bigmon-core/commit/99c8881fe1f56fd45e6e5713daf313c7565b899c))


## v1.0.5 (2026-05-05)

### Bug Fixes

- Add v prefix to release tags
  ([`48d7c4a`](https://github.com/PanDAWMS/panda-bigmon-core/commit/48d7c4a145106de5c339fc0caec5c4a0c57a7dbc))


## v1.0.4 (2026-05-04)

### Bug Fixes

- Check job proddblock in taskflow view
  ([`250998c`](https://github.com/PanDAWMS/panda-bigmon-core/commit/250998c6e0a186d97dc041f6a44d24cf75f2bb84))


## v1.0.3 (2026-05-04)

### Bug Fixes

- Start using cache in github actions
  ([`cce3cbb`](https://github.com/PanDAWMS/panda-bigmon-core/commit/cce3cbbba96b6062e517a57c49fa9664117c516d))


## v1.0.2 (2026-05-04)

### Bug Fixes

- Add using of cache to github actions
  ([`69eb17e`](https://github.com/PanDAWMS/panda-bigmon-core/commit/69eb17ec683e0db73d286eb9df45e5afc48a9cc2))

- Improve dockerfile to speed up building
  ([`7e6b169`](https://github.com/PanDAWMS/panda-bigmon-core/commit/7e6b16958a40330941e683af017a8856e0b49e89))


## v1.0.1 (2026-04-27)

### Bug Fixes

- Add check of disk usage to servicemon and decrease threshold to 80
  ([`7489c47`](https://github.com/PanDAWMS/panda-bigmon-core/commit/7489c47208545b7c9be562f6a9dd692a3592032d))

- Add support of 'field=*' wildcard
  ([`25985e6`](https://github.com/PanDAWMS/panda-bigmon-core/commit/25985e6b56e863713135ac05db50a1fca237e1c7))


## v1.0.0 (2026-04-27)

### Bug Fixes

- Add DB_SCHEMA_DEFT for ORACLE_ATLAS_TB and use it in DEFT model
  ([`5fb41ad`](https://github.com/PanDAWMS/panda-bigmon-core/commit/5fb41ad88b062161732fa0df1810c8f5b80e1b1d))

- Add semantic release to github actions for versioning
  ([`a98f697`](https://github.com/PanDAWMS/panda-bigmon-core/commit/a98f69774130970d28abce040c61c78a735a4523))

- Get datasets info for all tasks once in workflow progress view
  ([`43618f0`](https://github.com/PanDAWMS/panda-bigmon-core/commit/43618f02742d480cf926fcba477acef8074cbc62))

- Remove multiprocessing
  ([`4fd386c`](https://github.com/PanDAWMS/panda-bigmon-core/commit/4fd386c538650f6d72a0d6b509bdef732216ad1d))

- Set default wsgi path
  ([`a03ee77`](https://github.com/PanDAWMS/panda-bigmon-core/commit/a03ee77105f79a34185fee44df59cc8bb638669e))

- Set default wsgi path
  ([`f5b0fbc`](https://github.com/PanDAWMS/panda-bigmon-core/commit/f5b0fbcdd0240082b8855a24a3af64f14b7a5fdf))

- Toml config fix
  ([`5d7dec0`](https://github.com/PanDAWMS/panda-bigmon-core/commit/5d7dec0ebd2a2e83f36edb02a26b80eb2982f64f))


## v0.7.11 (2026-04-17)


## v0.7.10 (2026-04-02)


## v0.7.9 (2026-04-01)


## v0.7.8 (2026-04-01)

### Bug Fixes

- **docker**: Pin oracledb to 2.0.1 to fix Django 5.0.8 compatibility
  ([`7313bc1`](https://github.com/PanDAWMS/panda-bigmon-core/commit/7313bc132a7e9a65ae8b5dce5bdd2e7fe31b042b))


## v0.7.7 (2025-11-20)


## v0.7.6 (2025-09-18)


## v0.7.5 (2025-09-16)


## v0.7.4 (2025-09-16)


## v0.7.3 (2025-06-24)


## v0.7.2 (2025-06-19)


## v0.7.1 (2025-04-29)


## v0.6.33 (2025-04-25)


## v0.6.32 (2025-04-25)


## v0.6.31 (2025-04-24)


## v0.6.30 (2025-03-14)


## v0.6.29 (2025-03-14)


## v0.6.28 (2025-03-14)


## v0.6.27 (2024-11-26)


## v0.6.26 (2024-11-25)


## v0.6.25 (2024-11-22)


## v0.6.22 (2024-11-21)


## v0.6.21 (2024-11-20)


## v0.6.20 (2024-09-11)


## v0.6.19 (2024-09-11)


## v0.6.18 (2024-09-10)


## v0.6.17 (2024-09-09)


## v0.6.16 (2024-09-06)


## v0.6.15 (2024-08-27)


## v0.6.14 (2024-08-07)


## v0.6.13 (2024-08-07)


## v0.6.12 (2024-08-06)


## v0.6.11 (2024-06-17)


## v0.6.10 (2024-06-14)


## v0.6.9 (2024-06-14)


## v0.6.8 (2024-05-31)


## v0.6.7 (2024-05-30)


## v0.6.6 (2024-05-30)


## v0.6.4 (2024-05-28)


## v0.6.3 (2024-01-31)


## v0.6.2 (2023-10-26)


## v0.6.1 (2023-10-17)


## v0.6.0 (2023-10-05)


## v0.5.6 (2023-06-13)


## v0.5.5 (2023-06-11)


## v0.5.4 (2023-06-09)


## v0.5.3 (2023-06-09)


## v0.5.2 (2023-06-06)


## v0.5.1 (2023-05-25)


## v0.5.0 (2023-05-25)


## v0.4.9 (2023-05-23)


## v0.4.8 (2023-05-22)


## v0.4.7 (2023-04-26)


## v0.4.6 (2023-04-24)


## v0.4.5 (2023-04-20)


## v0.4.4 (2023-04-19)


## v0.4.3 (2023-03-29)


## v0.4.2 (2023-03-09)


## v0.4.1 (2023-03-09)


## v0.4.0 (2023-03-08)


## v0.3.12 (2023-02-14)


## v0.3.11 (2022-11-18)


## v0.3.10 (2022-11-17)


## v0.3.9 (2022-11-16)


## v0.3.8 (2022-11-09)


## v0.3.7 (2022-11-09)


## v0.3.6 (2022-11-08)


## v0.3.5 (2022-11-07)


## v0.3.4 (2022-10-06)


## v0.3.3 (2022-09-20)


## v0.3.2 (2022-08-31)


## v0.3.1 (2022-08-31)


## v0.3.0 (2022-07-19)

- Initial Release
