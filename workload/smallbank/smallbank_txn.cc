// Author: Hongyao Zhao
// Copyright (c) 2024

#include "workload/friend_graph.h"
#include "smallbank/smallbank_txn.h"

// Both transfers and amalgamations link checking accounts. The extra
// savings row of an amalgamation can have a different page owner.
static uint64_t PickAccount(const SmallBank* bank, uint64_t* seed,
                            const affinity::AnchorPartitions& partitions, int first = -1) {
  auto draw = [&] { return FastRand(seed) / 4294967296.0; };
  if (first < 0)
    return affinity::PickAnchor(bank->num_accounts_global, bank->num_hot_global,
                                bank->tx_hot_rate, draw, partitions);
  return affinity::PickId(first, bank->num_accounts_global, bank->num_hot_global,
                          bank->tx_hot_rate, draw, partitions, true);
}

/******************** The original logic (Transaction) start ********************/
bool SmallBankDTX::TxAmalgamate(SmallBank* smallbank_client, uint64_t* seed, tx_id_t tx_id, DTX* dtx, bool is_partitioned , std::vector<std::vector<ZipFanGen>> *zipfans, IdReuseWindow* id_window) {
  // 获取事务开始 ts
  dtx->TxBegin(tx_id);
  float amount = 0;
  
  // 生成账号
  uint64_t acct_id_0, acct_id_1;
  if (affinity::workload) {
    acct_id_0 = PickAccount(smallbank_client, seed, affinity::checking);
    acct_id_1 = PickAccount(smallbank_client, seed, affinity::checking, acct_id_0);
  } else if (zipfans == nullptr){
    // 非 zipfans 模式，在此模式下，冷热分区，每个热页面的访问概率是一样的，每个冷页面的访问概率也是一样的，可以在 smallbank_config.json 里面设置 TX_HOT 来控制冷热页面访问的比例
    // 第一个账号 acct_id_0，是 saving 表的
    smallbank_client->get_account(seed, &acct_id_0, dtx, is_partitioned, dtx->compute_server->get_node()->getNodeID() , 0);
    // 第二个账号，acct_id_1，checking 表
    do {
      smallbank_client->get_account(seed , &acct_id_1 , dtx , is_partitioned , dtx->compute_server->get_node()->get_node_id() , 1);
    } while (acct_id_0 == acct_id_1);
  }else{
    // zipfian 负载模式
    node_id_t target_node_id;
    if (is_partitioned){
        // do {
        //     target_node_id = FastRand(seed) % ComputeNodeCount;
        // }while(target_node_id == dtx->compute_server->getNodeID());
        target_node_id = FastRand(seed) % ComputeNodeCount;
    } else {
        target_node_id = dtx->compute_server->getNodeID();
    }
    smallbank_client->get_account(acct_id_0 , &(*zipfans)[target_node_id][1] , dtx , seed , 1 , target_node_id, id_window);
    do {
      smallbank_client->get_account(acct_id_1 , &(*zipfans)[target_node_id][0] , dtx , seed , 0 , target_node_id, id_window, &acct_id_0);
    } while (acct_id_0 == acct_id_1);
  }

  // Update the account window after all targets are chosen, even if execution later aborts.
  if (id_window && smallbank_client->id_reuse_prob > 0.0) {
    id_window->Remember(acct_id_0, smallbank_client->id_reuse_window_size);
    id_window->Remember(acct_id_1, smallbank_client->id_reuse_window_size);
  }

  smallbank_savings_key_t sav_key_0;
  sav_key_0.acct_id = acct_id_0;
  auto sav_obj_0 = std::make_shared<DataItem>((table_id_t)SmallBankTableType::kSavingsTable);
  dtx->AddToReadWriteSet(sav_obj_0, sav_key_0.item_key, [&](DataItem& item) {
    auto* value = reinterpret_cast<smallbank_savings_val_t*>(item.value);
    amount = value->bal;
    value->bal = 0;
  });

  smallbank_checking_key_t chk_key_0;
  chk_key_0.acct_id = acct_id_0;
  auto chk_obj_0 = std::make_shared<DataItem>((table_id_t)SmallBankTableType::kCheckingTable);
  dtx->AddToReadWriteSet(chk_obj_0, chk_key_0.item_key, [&](DataItem& item) {
    auto* value = reinterpret_cast<smallbank_checking_val_t*>(item.value);
    amount += value->bal;
    value->bal = 0;
  });

  smallbank_checking_key_t chk_key_1;
  chk_key_1.acct_id = acct_id_1;
  auto chk_obj_1 = std::make_shared<DataItem>((table_id_t)SmallBankTableType::kCheckingTable);
  dtx->AddToReadWriteSet(chk_obj_1, chk_key_1.item_key, [&](DataItem& item) {
    auto* value = reinterpret_cast<smallbank_checking_val_t*>(item.value);
    value->bal += amount;
  });
  
  // 执行事务
  if (!dtx->TxExe()) return false;
  
  smallbank_savings_val_t* sav_val_0 = (smallbank_savings_val_t*)sav_obj_0->value;
  smallbank_checking_val_t* chk_val_0 = (smallbank_checking_val_t*)chk_obj_0->value;
  smallbank_checking_val_t* chk_val_1 = (smallbank_checking_val_t*)chk_obj_1->value;
  if (sav_val_0->magic != smallbank_savings_magic) {
    LOG(FATAL) << "[FATAL] Read unmatch, saving 0 magic = " << sav_val_0->magic << " Original Magic = " << smallbank_savings_magic; 
    assert(false);
  }
  if (chk_val_0->magic != smallbank_checking_magic) {
    LOG(FATAL) << "[FATAL] Read unmatch, tid-cid-txid: " << dtx->t_id << "-" << dtx->coro_id << "-" << tx_id;
    assert(false);
  }
  if (chk_val_1->magic != smallbank_checking_magic) {
    LOG(FATAL) << "[FATAL] Read unmatch, tid-cid-txid: " << dtx->t_id << "-" << dtx->coro_id << "-" << tx_id;
    assert(false);
  }
  assert(sav_val_0->magic == smallbank_savings_magic);
  assert(chk_val_0->magic == smallbank_checking_magic);
  assert(chk_val_1->magic == smallbank_checking_magic);

  bool commit_status = dtx->TxCommit();
  
  return commit_status;
}

/* Calculate the sum of saving and checking kBalance */
bool SmallBankDTX::TxBalance(SmallBank* smallbank_client, uint64_t* seed, tx_id_t tx_id, DTX* dtx, bool is_partitioned , std::vector<std::vector<ZipFanGen>> *zip_fans, IdReuseWindow* id_window) {
  dtx->TxBegin(tx_id);
  /* Transaction parameters */
  uint64_t acct_id;
  if (affinity::workload) {
    acct_id = PickAccount(smallbank_client, seed, affinity::primary);
  } else if (zip_fans == nullptr){
    // 只在 saving 表
    smallbank_client->get_account(seed, &acct_id, dtx, is_partitioned,dtx->compute_server->get_node()->getNodeID() , 0);
  }else{
    node_id_t target_node_id;
    if (is_partitioned){
        // do {
        //     target_node_id = FastRand(seed) % ComputeNodeCount;
        // }while(target_node_id == dtx->compute_server->getNodeID());
        target_node_id = FastRand(seed) % ComputeNodeCount;
    } else {
        target_node_id = dtx->compute_server->getNodeID();
    }
    smallbank_client->get_account(acct_id , &(*zip_fans)[target_node_id][0] , dtx , seed , 0 , target_node_id, id_window);
  }

  /* Read from savings and checking tables */
  // Update the account window after all targets are chosen, even if execution later aborts.
  if (id_window && smallbank_client->id_reuse_prob > 0.0) {
    id_window->Remember(acct_id, smallbank_client->id_reuse_window_size);
  }

  smallbank_savings_key_t sav_key;
  sav_key.acct_id = acct_id;
  auto sav_obj = std::make_shared<DataItem>((table_id_t)SmallBankTableType::kSavingsTable);
  dtx->AddToReadOnlySet(sav_obj, sav_key.item_key);

  smallbank_checking_key_t chk_key;
  chk_key.acct_id = acct_id;
  auto chk_obj = std::make_shared<DataItem>((table_id_t)SmallBankTableType::kCheckingTable);
  dtx->AddToReadOnlySet(chk_obj, chk_key.item_key);

  if (!dtx->TxExe()) return false;

  smallbank_savings_val_t* sav_val = (smallbank_savings_val_t*)sav_obj->value;
  // smallbank_checking_val_t* chk_val = (smallbank_checking_val_t*)chk_obj->value;
  if (sav_val->magic != smallbank_savings_magic) {
    LOG(FATAL) << "[FATAL] Read unmatch, tid-cid-txid: " << dtx->t_id << "-" << dtx->coro_id << "-" << tx_id;
    assert(false);
  }

  bool commit_status = dtx->TxCommit();
  
  return commit_status;

  // return true;
}

/* Add $1.3 to acct_id's checking account */
bool SmallBankDTX::TxDepositChecking(SmallBank* smallbank_client, uint64_t* seed, tx_id_t tx_id, DTX* dtx, bool is_partitioned , std::vector<std::vector<ZipFanGen>> *zip_fans, IdReuseWindow* id_window) {
  dtx->TxBegin(tx_id);
  /* Transaction parameters */
  uint64_t acct_id;
  if (affinity::workload) {
    acct_id = PickAccount(smallbank_client, seed, affinity::checking);
  } else if (zip_fans == nullptr){
    // checking 表账号
    smallbank_client->get_account(seed, &acct_id, dtx, is_partitioned,dtx->compute_server->get_node()->getNodeID() , 1);
  }else {
    node_id_t target_node_id;
    if (is_partitioned){
        // do {
        //     target_node_id = FastRand(seed) % ComputeNodeCount;
        // }while(target_node_id == dtx->compute_server->getNodeID());
        target_node_id = FastRand(seed) % ComputeNodeCount;
    } else {
        target_node_id = dtx->compute_server->getNodeID();
    }
    smallbank_client->get_account(acct_id , &(*zip_fans)[target_node_id][1] , dtx , seed , 1 , target_node_id, id_window);
  }
  float amount = 1.3;

  /* Read from checking table */
  // Update the account window after all targets are chosen, even if execution later aborts.
  if (id_window && smallbank_client->id_reuse_prob > 0.0) {
    id_window->Remember(acct_id, smallbank_client->id_reuse_window_size);
  }

  smallbank_checking_key_t chk_key;
  chk_key.acct_id = acct_id;
  auto chk_obj = std::make_shared<DataItem>((table_id_t)SmallBankTableType::kCheckingTable);
  dtx->AddToReadWriteSet(chk_obj, chk_key.item_key, [&](DataItem& item) {
    auto* value = reinterpret_cast<smallbank_checking_val_t*>(item.value);
    value->bal += amount;
  });

  if (!dtx->TxExe()) return false;

  /* If we are here, execution succeeded and we have a lock*/
  smallbank_checking_val_t* chk_val = (smallbank_checking_val_t*)chk_obj->value;
  if (chk_val->magic != smallbank_checking_magic) {
    LOG(FATAL) << "[FATAL] Read unmatch, tid-cid-txid: " << dtx->t_id << "-" << dtx->coro_id << "-" << tx_id;
    assert(false);
  }

  bool commit_status = dtx->TxCommit();

  return commit_status;
  // return true;
}

/* Send $5 from acct_id_0's checking account to acct_id_1's checking account */
bool SmallBankDTX::TxSendPayment(SmallBank* smallbank_client, uint64_t* seed, tx_id_t tx_id, DTX* dtx, bool is_partitioned , std::vector<std::vector<ZipFanGen>> *zip_fans, IdReuseWindow* id_window,
                                const smallbank_payment::Payment* payment) {
  dtx->TxBegin(tx_id);
  /* Transaction parameters: send money from acct_id_0 to acct_id_1 */
  uint64_t acct_id_0, acct_id_1;
  if (payment) {
    acct_id_0 = payment->payer;
    acct_id_1 = payment->payee;
  } else if (affinity::workload) {
    acct_id_0 = PickAccount(smallbank_client, seed, affinity::checking);
    acct_id_1 = PickAccount(smallbank_client, seed, affinity::checking, acct_id_0);
  } else if (zip_fans == nullptr){
    smallbank_client->get_account(seed , &acct_id_0 , dtx , is_partitioned , dtx->compute_server->getNodeID() , 1);
    do {
      smallbank_client->get_account(seed , &acct_id_1 , dtx , is_partitioned , dtx->compute_server->getNodeID() , 0);
    } while (acct_id_0 == acct_id_1);
  }else {
    node_id_t target_node_id;
    if (is_partitioned){
        // do {
        //     target_node_id = FastRand(seed) % ComputeNodeCount;
        // }while(target_node_id == dtx->compute_server->getNodeID());
        target_node_id = FastRand(seed) % ComputeNodeCount;
    } else {
        target_node_id = dtx->compute_server->getNodeID();
    }
    smallbank_client->get_account(acct_id_0 , &(*zip_fans)[target_node_id][1] , dtx , seed , 1 , target_node_id, id_window);
    do {
      smallbank_client->get_account(acct_id_1 , &(*zip_fans)[target_node_id][0] , dtx , seed , 0 , target_node_id, id_window, &acct_id_0);
    } while (acct_id_0 == acct_id_1);
  }

  // Update the account window after all targets are chosen, even if execution later aborts.
  if (id_window && smallbank_client->id_reuse_prob > 0.0) {
    id_window->Remember(acct_id_0, smallbank_client->id_reuse_window_size);
    id_window->Remember(acct_id_1, smallbank_client->id_reuse_window_size);
  }

  float amount = 5.0;
  bool transfer = false;

  /* Read from checking table */
  smallbank_checking_key_t chk_key_0;
  chk_key_0.acct_id = acct_id_0;
  auto chk_obj_0 = std::make_shared<DataItem>((table_id_t)SmallBankTableType::kCheckingTable);
  dtx->AddToReadWriteSet(chk_obj_0, chk_key_0.item_key, [&](DataItem& item) {
    auto* value = reinterpret_cast<smallbank_checking_val_t*>(item.value);
    transfer = value->bal >= amount;
    if (transfer) value->bal -= amount;
  });

  /* Read from checking account for acct_id_1 */
  smallbank_checking_key_t chk_key_1;
  chk_key_1.acct_id = acct_id_1;
  auto chk_obj_1 = std::make_shared<DataItem>((table_id_t)SmallBankTableType::kCheckingTable);
  dtx->AddToReadWriteSet(chk_obj_1, chk_key_1.item_key, [&](DataItem& item) {
    auto* value = reinterpret_cast<smallbank_checking_val_t*>(item.value);
    if (transfer) value->bal += amount;
  });

  if (!dtx->TxExe()) return false;

  /* if we are here, execution succeeded and we have locks */
  smallbank_checking_val_t* chk_val_0 = (smallbank_checking_val_t*)chk_obj_0->value;
  smallbank_checking_val_t* chk_val_1 = (smallbank_checking_val_t*)chk_obj_1->value;
  if (chk_val_0->magic != smallbank_checking_magic) {
    LOG(FATAL) << "[FATAL] Read unmatch, tid-cid-txid: " << dtx->t_id << "-" << dtx->coro_id << "-" << tx_id;
    assert(false);
  }
  if (chk_val_1->magic != smallbank_checking_magic) {
    LOG(FATAL) << "[FATAL] Read unmatch, tid-cid-txid: " << dtx->t_id << "-" << dtx->coro_id << "-" << tx_id;
    assert(false);
  }

  bool commit_status = dtx->TxCommit();

  return commit_status;

  // return true;
}

/* Add $20 to acct_id's saving's account */
bool SmallBankDTX::TxTransactSaving(SmallBank* smallbank_client, uint64_t* seed, tx_id_t tx_id, DTX* dtx, bool is_partitioned , std::vector<std::vector<ZipFanGen>> *zip_fans, IdReuseWindow* id_window) {
  dtx->TxBegin(tx_id);

  uint64_t acct_id;
  if (affinity::workload) {
    acct_id = PickAccount(smallbank_client, seed, affinity::primary);
  } else if (zip_fans == nullptr){
    smallbank_client->get_account(seed, &acct_id,dtx, is_partitioned,dtx->compute_server->get_node()->getNodeID() , 0);
  }else{
    node_id_t target_node_id;
    if (is_partitioned){
        // do {
        //     target_node_id = FastRand(seed) % ComputeNodeCount;
        // }while(target_node_id == dtx->compute_server->getNodeID());
        target_node_id = FastRand(seed) % ComputeNodeCount;
    } else {
        target_node_id = dtx->compute_server->getNodeID();
    }
    smallbank_client->get_account(acct_id , &(*zip_fans)[target_node_id][0] , dtx , seed , 0 , target_node_id, id_window);
  }

  float amount = 20.20;

  /* Read from saving table */
  // Update the account window after all targets are chosen, even if execution later aborts.
  if (id_window && smallbank_client->id_reuse_prob > 0.0) {
    id_window->Remember(acct_id, smallbank_client->id_reuse_window_size);
  }

  smallbank_savings_key_t sav_key;
  sav_key.acct_id = acct_id;
  auto sav_obj = std::make_shared<DataItem>((table_id_t)SmallBankTableType::kSavingsTable);
  dtx->AddToReadWriteSet(sav_obj, sav_key.item_key, [&](DataItem& item) {
    auto* value = reinterpret_cast<smallbank_savings_val_t*>(item.value);
    value->bal += amount;
  });


  if (!dtx->TxExe()) return false;

  /* If we are here, execution succeeded and we have a lock */
  smallbank_savings_val_t* sav_val = (smallbank_savings_val_t*)sav_obj->value;
  if (sav_val->magic != smallbank_savings_magic) {
    LOG(FATAL) << "[FATAL] Read unmatch, tid-cid-txid: " << dtx->t_id << "-" << dtx->coro_id << "-" << tx_id;
    assert(false);
  }
  // assert(sav_val->magic == smallbank_savings_magic);

  bool commit_status = dtx->TxCommit();

  return commit_status;
  // return true;
}

/* Read saving and checking kBalance + update checking kBalance unconditionally */
bool SmallBankDTX::TxWriteCheck(SmallBank* smallbank_client, uint64_t* seed, tx_id_t tx_id, DTX* dtx, bool is_partitioned , std::vector<std::vector<ZipFanGen>> *zip_fans, IdReuseWindow* id_window) {
  dtx->TxBegin(tx_id);
  /* Transaction parameters */
  uint64_t acct_id;
  if (affinity::workload) {
    acct_id = PickAccount(smallbank_client, seed, affinity::primary);
  } else if (zip_fans == nullptr){
    smallbank_client->get_account(seed, &acct_id, dtx, is_partitioned,dtx->compute_server->get_node()->getNodeID() , 0);
  }else{
    node_id_t target_node_id;
    if (is_partitioned){
        // do {
        //     target_node_id = FastRand(seed) % ComputeNodeCount;
        // }while(target_node_id == dtx->compute_server->getNodeID());
        target_node_id = FastRand(seed) % ComputeNodeCount;
    } else {
        target_node_id = dtx->compute_server->getNodeID();
    }
    smallbank_client->get_account(acct_id , &(*zip_fans)[target_node_id][0] , dtx , seed , 0 , target_node_id, id_window);
  }

  // Update the account window after all targets are chosen, even if execution later aborts.
  if (id_window && smallbank_client->id_reuse_prob > 0.0) {
    id_window->Remember(acct_id, smallbank_client->id_reuse_window_size);
  }

  float amount = 5.0;

  /* Read from savings. Read checking record for update. */
  smallbank_savings_key_t sav_key;
  sav_key.acct_id = acct_id;
  auto sav_obj = std::make_shared<DataItem>((table_id_t)SmallBankTableType::kSavingsTable);
  dtx->AddToReadOnlySet(sav_obj, sav_key.item_key);

  smallbank_checking_key_t chk_key;
  chk_key.acct_id = acct_id;
  auto chk_obj = std::make_shared<DataItem>((table_id_t)SmallBankTableType::kCheckingTable);
  dtx->AddToReadWriteSet(chk_obj, chk_key.item_key, [&](DataItem& item) {
    auto* sav = reinterpret_cast<smallbank_savings_val_t*>(sav_obj->value);
    auto* chk = reinterpret_cast<smallbank_checking_val_t*>(item.value);
    chk->bal -= sav->bal + chk->bal < amount ? amount + 1 : amount;
  });

  if (!dtx->TxExe()) return false;

  smallbank_savings_val_t* sav_val = (smallbank_savings_val_t*)sav_obj->value;
  smallbank_checking_val_t* chk_val = (smallbank_checking_val_t*)chk_obj->value;
  // LJWrongTag
  if (sav_val->magic != smallbank_savings_magic) {
    LOG(FATAL) << "[FATAL] Read unmatch, tid-cid-txid: " << dtx->t_id << "-" << dtx->coro_id << "-" << tx_id;
    assert(false);
  }
  if (chk_val->magic != smallbank_checking_magic) {
    LOG(FATAL) << "[FATAL] Read unmatch, tid-cid-txid: " << dtx->t_id << "-" << dtx->coro_id << "-" << tx_id;
    assert(false);
  }
  // assert(sav_val->magic == smallbank_savings_magic);
  // assert(chk_val->magic == smallbank_checking_magic);



  bool commit_status = dtx->TxCommit();

  return commit_status;
}

/******************** The business logic (Transaction) end ********************/


/******************** The long transaction logic (Transaction) start ********************/
bool SmallBankDTX::LongTxAmalgamate(SmallBank* smallbank_client, uint64_t* seed, tx_id_t tx_id, DTX* dtx, bool is_partitioned) {
  dtx->TxBegin(tx_id);
  float amount[LongTxnSize] = {};
  /* Transaction parameters */
  uint64_t acct_id_0[LongTxnSize], acct_id_1[LongTxnSize];
  for (int i = 0; i < LongTxnSize; i++) {
    smallbank_client->get_account(seed , &acct_id_0[i] , dtx , is_partitioned , dtx->compute_server->getNodeID() , 1);
    do {
      smallbank_client->get_account(seed , &acct_id_1[i] , dtx , is_partitioned , dtx->compute_server->getNodeID() , 0);
    }while(acct_id_0[i] == acct_id_1[i]);
  }
  /* Read from savings and checking tables for acct_id_0 */
  smallbank_savings_key_t sav_key_0[LongTxnSize];
  smallbank_checking_key_t chk_key_0[LongTxnSize];
  std::shared_ptr<DataItem> sav_obj_0[LongTxnSize];
  std::shared_ptr<DataItem> chk_obj_0[LongTxnSize];
  for (int i = 0; i < LongTxnSize; i++) {
    sav_key_0[i].acct_id = acct_id_0[i];
    sav_obj_0[i] = std::make_shared<DataItem>((table_id_t)SmallBankTableType::kSavingsTable);
    dtx->AddToReadWriteSet(sav_obj_0[i], sav_key_0[i].item_key, [&, i](DataItem& item) {
      auto* value = reinterpret_cast<smallbank_savings_val_t*>(item.value);
      amount[i] = value->bal;
      value->bal = 0;
    });

    chk_key_0[i].acct_id = acct_id_0[i];
    chk_obj_0[i] = std::make_shared<DataItem>((table_id_t)SmallBankTableType::kCheckingTable);
    dtx->AddToReadWriteSet(chk_obj_0[i], chk_key_0[i].item_key, [&, i](DataItem& item) {
      auto* value = reinterpret_cast<smallbank_checking_val_t*>(item.value);
      amount[i] += value->bal;
      value->bal = 0;
    });
  }

  /* Read from checking account for acct_id_1 */
  smallbank_checking_key_t chk_key_1[LongTxnSize];
  std::shared_ptr<DataItem> chk_obj_1[LongTxnSize];
  for (int i = 0; i < LongTxnSize; i++) {
    chk_key_1[i].acct_id = acct_id_1[i];
    chk_obj_1[i] = std::make_shared<DataItem>((table_id_t)SmallBankTableType::kCheckingTable);
    dtx->AddToReadWriteSet(chk_obj_1[i], chk_key_1[i].item_key, [&, i](DataItem& item) {
      auto* value = reinterpret_cast<smallbank_checking_val_t*>(item.value);
      value->bal += amount[i];
    });
  }
  if (!dtx->TxExe()) return false;
  
  /* If we are here, execution succeeded and we have locks */
  for (int i = 0; i < LongTxnSize; i++) {
    smallbank_savings_val_t* sav_val_0 = (smallbank_savings_val_t*)sav_obj_0[i]->value;
    smallbank_checking_val_t* chk_val_0 = (smallbank_checking_val_t*)chk_obj_0[i]->value;
    smallbank_checking_val_t* chk_val_1 = (smallbank_checking_val_t*)chk_obj_1[i]->value;
    if (sav_val_0->magic != smallbank_savings_magic) {
      LOG(FATAL) << "[FATAL] Read unmatch, tid-cid-txid: " << dtx->t_id << "-" << dtx->coro_id << "-" << tx_id;
      assert(false);
    }
    if (chk_val_0->magic != smallbank_checking_magic) {
      LOG(FATAL) << "[FATAL] Read unmatch, tid-cid-txid: " << dtx->t_id << "-" << dtx->coro_id << "-" << tx_id;
      assert(false);
    }
    if (chk_val_1->magic != smallbank_checking_magic) {
      LOG(FATAL) << "[FATAL] Read unmatch, tid-cid-txid: " << dtx->t_id << "-" << dtx->coro_id << "-" << tx_id;
      assert(false);
    }
    // assert(sav_val_0->magic == smallbank_savings_magic);
    // assert(chk_val_0->magic == smallbank_checking_magic);
    // assert(chk_val_1->magic == smallbank_checking_magic);

  }

  bool commit_status = dtx->TxCommit();
  
  return commit_status;
}

/* Calculate the sum of saving and checking kBalance */
bool SmallBankDTX::LongTxBalance(SmallBank* smallbank_client, uint64_t* seed, tx_id_t tx_id, DTX* dtx, bool is_partitioned) {
  dtx->TxBegin(tx_id);
  /* Transaction parameters */
  uint64_t acct_id[LongTxnSize];
  for(int i=0; i<LongTxnSize; i++) {
    smallbank_client->get_account(seed, &acct_id[i], dtx, is_partitioned,dtx->compute_server->get_node()->getNodeID());
  }

  /* Read from savings and checking tables */
  smallbank_savings_key_t sav_key[LongTxnSize];
  smallbank_checking_key_t chk_key[LongTxnSize];
  std::shared_ptr<DataItem> sav_obj[LongTxnSize];
  std::shared_ptr<DataItem> chk_obj[LongTxnSize];
  for (int i = 0; i < LongTxnSize; i++) {
    sav_key[i].acct_id = acct_id[i];
    sav_obj[i] = std::make_shared<DataItem>((table_id_t)SmallBankTableType::kSavingsTable);
    dtx->AddToReadOnlySet(sav_obj[i], sav_key[i].item_key);

    chk_key[i].acct_id = acct_id[i];
    chk_obj[i] = std::make_shared<DataItem>((table_id_t)SmallBankTableType::kCheckingTable);
    dtx->AddToReadOnlySet(chk_obj[i], chk_key[i].item_key);
  }

    if (!dtx->TxExe()) return false;

  for (int i = 0; i < LongTxnSize; i++) {
    smallbank_savings_val_t* sav_val = (smallbank_savings_val_t*)sav_obj[i]->value;
    smallbank_checking_val_t* chk_val = (smallbank_checking_val_t*)chk_obj[i]->value;
    if (sav_val->magic != smallbank_savings_magic) {
      LOG(FATAL) << "[FATAL] Read unmatch, tid-cid-txid: " << dtx->t_id << "-" << dtx->coro_id << "-" << tx_id;
      assert(false);
    }
    if (chk_val->magic != smallbank_checking_magic) {
      LOG(FATAL) << "[FATAL] Read unmatch, tid-cid-txid: " << dtx->t_id << "-" << dtx->coro_id << "-" << tx_id;
      assert(false);
    }
    // assert(sav_val->magic == smallbank_savings_magic);
    // assert(chk_val->magic == smallbank_checking_magic);
  }

  bool commit_status = dtx->TxCommit();
  
  return commit_status;
}

/* Add $1.3 to acct_id's checking account */
bool SmallBankDTX::LongTxDepositChecking(SmallBank* smallbank_client, uint64_t* seed, tx_id_t tx_id, DTX* dtx, bool is_partitioned) {
  dtx->TxBegin(tx_id);
  /* Transaction parameters */
  uint64_t acct_id[LongTxnSize];
  for(int i=0; i<LongTxnSize; i++){
    smallbank_client->get_account(seed, &acct_id[i], dtx, is_partitioned,dtx->compute_server->get_node()->getNodeID());
  }
  float amount = 1.3;

  /* Read from checking table */
  smallbank_checking_key_t chk_key[LongTxnSize];
  std::shared_ptr<DataItem> chk_obj[LongTxnSize];
  for (int i = 0; i < LongTxnSize; i++) {
    chk_key[i].acct_id = acct_id[i];
    chk_obj[i] = std::make_shared<DataItem>((table_id_t)SmallBankTableType::kCheckingTable);
    dtx->AddToReadWriteSet(chk_obj[i], chk_key[i].item_key, [&, i](DataItem& item) {
      auto* value = reinterpret_cast<smallbank_checking_val_t*>(item.value);
      value->bal += amount;
    });
  }

  if (!dtx->TxExe()) return false;

  /* If we are here, execution succeeded and we have a lock*/
  for (int i = 0; i < LongTxnSize; i++) {
    smallbank_checking_val_t* chk_val = (smallbank_checking_val_t*)chk_obj[i]->value;
    if (chk_val->magic != smallbank_checking_magic) {
      LOG(FATAL) << "[FATAL] Read unmatch, tid-cid-txid: " << dtx->t_id << "-" << dtx->coro_id << "-" << tx_id;
      assert(false);
    }

  }

  bool commit_status = dtx->TxCommit();

  return commit_status;
  // return true;
}

/* Send $5 from acct_id_0's checking account to acct_id_1's checking account */
bool SmallBankDTX::LongTxSendPayment(SmallBank* smallbank_client, uint64_t* seed, tx_id_t tx_id, DTX* dtx, bool is_partitioned) {
  dtx->TxBegin(tx_id);
  /* Transaction parameters: send money from acct_id_0 to acct_id_1 */
  uint64_t acct_id_0[LongTxnSize], acct_id_1[LongTxnSize];
  for(int i=0; i<LongTxnSize; i++){
    smallbank_client->get_account(seed , &acct_id_0[i] , dtx , is_partitioned , dtx->compute_server->getNodeID() , 1);
    do {
      smallbank_client->get_account(seed , &acct_id_1[i] , dtx , is_partitioned , dtx->compute_server->getNodeID() , 0);
    }while(acct_id_0[i] == acct_id_1[i]);
  }
  float amount = 5.0;

  /* Read from checking table */
  smallbank_checking_key_t chk_key_0[LongTxnSize];
  smallbank_checking_key_t chk_key_1[LongTxnSize];
  std::shared_ptr<DataItem> chk_obj_0[LongTxnSize];
  std::shared_ptr<DataItem> chk_obj_1[LongTxnSize];
  for (int i = 0; i < LongTxnSize; i++) {
    chk_key_0[i].acct_id = acct_id_0[i];
    chk_obj_0[i] = std::make_shared<DataItem>((table_id_t)SmallBankTableType::kCheckingTable);
    // Keep the original write locks during the all-accounts balance check.
    // An unchanged-value callback also covers the insufficient-funds commit.
    dtx->AddToReadWriteSet(chk_obj_0[i], chk_key_0[i].item_key, [](DataItem&) {});

    chk_key_1[i].acct_id = acct_id_1[i];
    chk_obj_1[i] = std::make_shared<DataItem>((table_id_t)SmallBankTableType::kCheckingTable);
    dtx->AddToReadWriteSet(chk_obj_1[i], chk_key_1[i].item_key, [](DataItem&) {});
  }

  if (!dtx->TxExe()) return false;

  for(int i=0; i<LongTxnSize; i++){
    smallbank_checking_val_t* chk_val_0 = (smallbank_checking_val_t*)chk_obj_0[i]->value;
    smallbank_checking_val_t* chk_val_1 = (smallbank_checking_val_t*)chk_obj_1[i]->value;
    if (chk_val_0->magic != smallbank_checking_magic) {
      LOG(FATAL) << "[FATAL] Read unmatch, tid-cid-txid: " << dtx->t_id << "-" << dtx->coro_id << "-" << tx_id;
      assert(false);
    }
    if (chk_val_1->magic != smallbank_checking_magic) {
      LOG(FATAL) << "[FATAL] Read unmatch, tid-cid-txid: " << dtx->t_id << "-" << dtx->coro_id << "-" << tx_id;
      assert(false);
    }
    // assert(chk_val_0->magic == smallbank_checking_magic);
    // assert(chk_val_1->magic == smallbank_checking_magic);
  }
  for(int i=0; i<LongTxnSize; i++){
    smallbank_checking_val_t* chk_val_0 = (smallbank_checking_val_t*)chk_obj_0[i]->value;
    if (chk_val_0->bal < amount) {
      // Insufficient funds: commit without changing any balances.
      return dtx->TxCommit();
    }
  }

  for(int i=0; i<LongTxnSize; i++){
    dtx->AddToReadWriteSet(std::make_shared<DataItem>((table_id_t)SmallBankTableType::kCheckingTable),
        chk_key_0[i].item_key,
        [amount](DataItem& item) {
          reinterpret_cast<smallbank_checking_val_t*>(item.value)->bal -= amount;
        });
    dtx->AddToReadWriteSet(std::make_shared<DataItem>((table_id_t)SmallBankTableType::kCheckingTable),
        chk_key_1[i].item_key,
        [amount](DataItem& item) {
          reinterpret_cast<smallbank_checking_val_t*>(item.value)->bal += amount;
        });
  }

  if (!dtx->TxExe()) return false;

  bool commit_status = dtx->TxCommit();
  return commit_status;
}

/* Add $20 to acct_id's saving's account */
bool SmallBankDTX::LongTxTransactSaving(SmallBank* smallbank_client, uint64_t* seed, tx_id_t tx_id, DTX* dtx, bool is_partitioned) {
  dtx->TxBegin(tx_id);
  /* Transaction parameters */
  uint64_t acct_id[LongTxnSize];
  for(int i=0; i<LongTxnSize; i++){
    smallbank_client->get_account(seed, &acct_id[i],dtx, is_partitioned,dtx->compute_server->get_node()->getNodeID());
  }
  float amount = 20.20;

  /* Read from saving table */
  smallbank_savings_key_t sav_key[LongTxnSize];
  std::shared_ptr<DataItem> sav_obj[LongTxnSize];
  for(int i=0; i<LongTxnSize; i++){
    sav_key[i].acct_id = acct_id[i];
    sav_obj[i] = std::make_shared<DataItem>((table_id_t)SmallBankTableType::kSavingsTable);
    dtx->AddToReadWriteSet(sav_obj[i], sav_key[i].item_key, [&, i](DataItem& item) {
      auto* value = reinterpret_cast<smallbank_savings_val_t*>(item.value);
      value->bal += amount;
    });
  }

  if (!dtx->TxExe()) return false;

  /* If we are here, execution succeeded and we have a lock */
  for(int i=0; i<LongTxnSize; i++){
    smallbank_savings_val_t* sav_val = (smallbank_savings_val_t*)sav_obj[i]->value;
    if (sav_val->magic != smallbank_savings_magic) {
      LOG(FATAL) << "[FATAL] Read unmatch, tid-cid-txid: " << dtx->t_id << "-" << dtx->coro_id << "-" << tx_id;
      assert(false);
    }
    // assert(sav_val->magic == smallbank_savings_magic);
  }
  // assert(sav_val->magic == smallbank_savings_magic);

  bool commit_status = dtx->TxCommit();

  return commit_status;
  // return true;
}

/* Read saving and checking kBalance + update checking kBalance unconditionally */
bool SmallBankDTX::LongTxWriteCheck(SmallBank* smallbank_client, uint64_t* seed, tx_id_t tx_id, DTX* dtx, bool is_partitioned) {
  dtx->TxBegin(tx_id);
  /* Transaction parameters */
  uint64_t acct_id[LongTxnSize];
  for(int i=0; i<LongTxnSize; i++){
    smallbank_client->get_account(seed, &acct_id[i], dtx, is_partitioned,dtx->compute_server->get_node()->getNodeID());
  }
  float amount = 5.0;

  /* Read from savings. Read checking record for update. */
  smallbank_savings_key_t sav_key[LongTxnSize];
  smallbank_checking_key_t chk_key[LongTxnSize];
  std::shared_ptr<DataItem> sav_obj[LongTxnSize];
  std::shared_ptr<DataItem> chk_obj[LongTxnSize];
  for(int i=0; i<LongTxnSize; i++){
    sav_key[i].acct_id = acct_id[i];
    sav_obj[i] = std::make_shared<DataItem>((table_id_t)SmallBankTableType::kSavingsTable);
    dtx->AddToReadOnlySet(sav_obj[i], sav_key[i].item_key);

    chk_key[i].acct_id = acct_id[i];
    chk_obj[i] = std::make_shared<DataItem>((table_id_t)SmallBankTableType::kCheckingTable);
    dtx->AddToReadWriteSet(chk_obj[i], chk_key[i].item_key, [&, i](DataItem& item) {
      auto* sav = reinterpret_cast<smallbank_savings_val_t*>(sav_obj[i]->value);
      auto* chk = reinterpret_cast<smallbank_checking_val_t*>(item.value);
      chk->bal -= sav->bal + chk->bal < amount ? amount + 1 : amount;
    });
  }
  if (!dtx->TxExe()) return false;

  for(int i=0; i<LongTxnSize; i++){
    smallbank_savings_val_t* sav_val = (smallbank_savings_val_t*)sav_obj[i]->value;
    smallbank_checking_val_t* chk_val = (smallbank_checking_val_t*)chk_obj[i]->value;
    if (sav_val->magic != smallbank_savings_magic) {
      LOG(FATAL) << "[FATAL] Read unmatch, tid-cid-txid: " << dtx->t_id << "-" << dtx->coro_id << "-" << tx_id;
      assert(false);
    }
    if (chk_val->magic != smallbank_checking_magic) {
      LOG(FATAL) << "[FATAL] Read unmatch, tid-cid-txid: " << dtx->t_id << "-" << dtx->coro_id << "-" << tx_id;
      assert(false);
    }
    // assert(sav_val->magic == smallbank_savings_magic);
    // assert(chk_val->magic == smallbank_checking_magic);


  }

  bool commit_status = dtx->TxCommit();

  return commit_status;
  // return true;
}

/******************** The long transaction logic (Transaction) end ********************/
