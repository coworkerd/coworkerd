KJ_TEST("cow283 audit streaming order and unwrap across credit batches") {
  kj::EventLoop loop;
  kj::WaitScope waitScope(loop);
  auto pipe = kj::newTwoWayPipe();
  CapabilityServerSet<test::TestStreaming> capSet;
  auto ownServer = kj::heap<TestStreamingImpl>();
  auto& server = *ownServer;
  auto serverCap = capSet.add(kj::mv(ownServer));
  auto paf = kj::newPromiseAndFulfiller<test::TestStreaming::Client>();
  TwoPartyClient tpClient(*pipe.ends[0], serverCap);
  TwoPartyClient tpServer(*pipe.ends[1], kj::mv(paf.promise), rpc::twoparty::Side::SERVER);
  auto clientCap = tpClient.bootstrap().castAs<test::TestStreaming>();
  kj::Promise<void> promise = kj::READY_NOW;
  uint count = 0;
  while (promise.poll(waitScope)) {
    promise.wait(waitScope);
    auto req = clientCap.doStreamIRequest();
    req.setI(++count);
    promise = req.send();
  }
  KJ_ASSERT(count > 10);
  auto unwrapPromise = capSet.getLocalServer(clientCap);
  KJ_ASSERT(!unwrapPromise.poll(waitScope));
  paf.fulfiller->fulfill(tpServer.bootstrap().castAs<test::TestStreaming>());
  clientCap.whenResolved().wait(waitScope);
  KJ_ASSERT(!unwrapPromise.poll(waitScope));

  uint completed = 0;
  auto completeNext = [&]() {
    KJ_ASSERT(completed < count, completed, count);
    KJ_ASSERT(server.iSum == completed + 1, server.iSum, completed);
    auto& fulfiller = KJ_ASSERT_NONNULL(server.fulfiller);
    KJ_ASSERT(fulfiller->isWaiting());
    server.iSum = 0;
    fulfiller->fulfill();
    ++completed;
  };
  while (!promise.poll(waitScope)) {
    KJ_ASSERT(!unwrapPromise.poll(waitScope));
    completeNext();
  }
  promise.wait(waitScope);
  KJ_LOG(INFO, "cow283 credit audit", count, completed);
  KJ_ASSERT(completed + 4 < count, completed, count);
  KJ_ASSERT(!unwrapPromise.poll(waitScope));
  {
    auto req = clientCap.doStreamIRequest();
    req.setI(++count);
    promise = req.send();
  }
  KJ_ASSERT(!promise.poll(waitScope));
  for (uint i = 0; i < 4; ++i) {
    completeNext();
    KJ_ASSERT(!promise.poll(waitScope));
  }
  KJ_ASSERT(!unwrapPromise.poll(waitScope));
  while (!unwrapPromise.poll(waitScope)) completeNext();
  KJ_ASSERT(&KJ_ASSERT_NONNULL(unwrapPromise.wait(waitScope)) == &server);
  KJ_ASSERT(completed == count - 1, completed, count);
  KJ_ASSERT(!promise.poll(waitScope));
  completeNext();
  promise.wait(waitScope);
  KJ_ASSERT(completed == count, completed, count);
  KJ_ASSERT(server.iSum == 0);
  KJ_LOG(INFO, "cow283 exact ordered completions", count, completed);
}

