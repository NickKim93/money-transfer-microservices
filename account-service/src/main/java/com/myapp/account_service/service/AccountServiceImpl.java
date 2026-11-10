package com.myapp.account_service.service;

import com.myapp.account_service.dto.request.AccountCreateRequestDto;
import com.myapp.account_service.dto.request.DepositRequestDto;
import com.myapp.account_service.dto.request.WithdrawRequestDto;
import com.myapp.account_service.dto.response.AccountResponseDto;
import com.myapp.account_service.dto.response.BalanceSumResponseDto;
import com.myapp.account_service.exception.AccountNotFoundException;
import com.myapp.account_service.exception.InvalidAccountOperationException;
import com.myapp.account_service.model.Account;
import com.myapp.account_service.repository.AccountRepository;
import java.math.BigDecimal;
import java.util.UUID;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
@Transactional(readOnly = true)
public class AccountServiceImpl implements AccountService {

    private final AccountRepository accountRepository;

    private final IdempotencyService idempotencyService;

    public AccountServiceImpl(
            AccountRepository accountRepository, IdempotencyService idempotencyService) {
        this.accountRepository = accountRepository;
        this.idempotencyService = idempotencyService;
    }

    @Override
    public AccountResponseDto getAccountById(UUID id) {
        Account account =
                accountRepository.findById(id).orElseThrow(() -> new AccountNotFoundException(id));

        return AccountResponseDto.fromEntity(account);
    }

    @Override
    public BalanceSumResponseDto getBalanceSum() {
        return new BalanceSumResponseDto(accountRepository.getBalanceSum());
    }

    @Override
    @Transactional
    public AccountResponseDto createAccount(AccountCreateRequestDto accountCreateRequest) {

        Account account =
                Account.builder()
                        .ownerName(accountCreateRequest.ownerName())
                        .balance(accountCreateRequest.balance())
                        .currency(accountCreateRequest.currency())
                        .build();

        Account savedAccount = accountRepository.save(account);
        return AccountResponseDto.fromEntity(savedAccount);
    }

    @Override
    @Transactional
    public AccountResponseDto withdraw(UUID id, WithdrawRequestDto withdrawRequestDto) {
        Account account =
                accountRepository.findById(id).orElseThrow(() -> new AccountNotFoundException(id));
        account.withdraw(withdrawRequestDto.amount());
        return AccountResponseDto.fromEntity(account);
    }

    @Override
    @Transactional
    public AccountResponseDto deposit(UUID id, DepositRequestDto depositRequestDto) {
        Account account =
                accountRepository.findById(id).orElseThrow(() -> new AccountNotFoundException(id));
        account.deposit(depositRequestDto.amount());
        return AccountResponseDto.fromEntity(account);
    }

    @Override
    @Transactional
    public AccountResponseDto transfer(
            UUID transferId, UUID fromAccountId, UUID toAccountId, BigDecimal amount) {

        if (transferId == null || fromAccountId == null || toAccountId == null) {
            throw new InvalidAccountOperationException("Transfer and account IDs are required");
        }
        if (fromAccountId.equals(toAccountId)) {
            throw new InvalidAccountOperationException("Cannot transfer to the same account");
        }
        if (amount == null || amount.signum() <= 0 || amount.stripTrailingZeros().scale() > 4) {
            // Событие не проходит REST-валидацию продьюсера: консьюмер проверяет контракт сам,
            // иначе NUMERIC(19,4) молча округлит баланс.
            throw new InvalidAccountOperationException(
                    "Amount must be positive with at most 4 decimal places");
        }
        // known gap: маркер откатывается вместе с бизнес-отказом, повторная доставка исполнит
        // перевод заново (README → «Известный долг»). Закрывается в W3 Day 2.
        idempotencyService.markProcessed(transferId);

        Account fromAccount =
                accountRepository
                        .findById(fromAccountId)
                        .orElseThrow(() -> new AccountNotFoundException(fromAccountId));
        Account toAccount =
                accountRepository
                        .findById(toAccountId)
                        .orElseThrow(() -> new AccountNotFoundException(toAccountId));

        if (!fromAccount.getCurrency().equalsIgnoreCase(toAccount.getCurrency())) {
            throw new InvalidAccountOperationException("Account currencies must match");
        }
        fromAccount.withdraw(amount);
        toAccount.deposit(amount);

        return AccountResponseDto.fromEntity(fromAccount);
    }
}
