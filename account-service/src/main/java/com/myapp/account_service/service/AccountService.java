package com.myapp.account_service.service;

import com.myapp.account_service.dto.request.AccountCreateRequestDto;
import com.myapp.account_service.dto.request.DepositRequestDto;
import com.myapp.account_service.dto.request.WithdrawRequestDto;
import com.myapp.account_service.dto.response.AccountResponseDto;
import com.myapp.account_service.dto.response.BalanceSumResponseDto;
import java.math.BigDecimal;
import java.util.UUID;

public interface AccountService {
    AccountResponseDto getAccountById(UUID accountId);

    BalanceSumResponseDto getBalanceSum();

    AccountResponseDto createAccount(AccountCreateRequestDto accountCreateRequest);

    AccountResponseDto withdraw(UUID accountId, WithdrawRequestDto withdrawRequestDto);

    AccountResponseDto deposit(UUID accountId, DepositRequestDto depositRequestDto);

    AccountResponseDto transfer(
            UUID transferId, UUID fromAccountId, UUID toAccountId, BigDecimal amount);
}
