package com.myapp.account_service.service;

import com.myapp.account_service.dto.request.AccountCreateRequestDto;
import com.myapp.account_service.dto.request.DepositRequestDto;
import com.myapp.account_service.dto.request.WithdrawRequestDto;
import com.myapp.account_service.dto.response.AccountResponseDto;
import com.myapp.account_service.dto.response.BalanceSumResponseDto;
import com.myapp.account_service.exception.AccountNotFoundException;
import com.myapp.account_service.idempotency.IdempotencyService;
import com.myapp.account_service.idempotency.TransferDecision;
import com.myapp.account_service.model.Account;
import com.myapp.account_service.repository.AccountRepository;
import java.math.BigDecimal;
import java.util.Optional;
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

    /**
     * Решение по переводу принимается один раз и сохраняется. Порядок внутри одной транзакции:
     *
     * <ol>
     *   <li>занять transferId (INSERT … ON CONFLICT DO NOTHING) — конкурентный дубль ждёт здесь на
     *       уникальном ключе и затем читает уже сохранённое решение;
     *   <li>проверить бизнес-правила;
     *   <li>сдвинуть деньги или записать отказ — и сохранить исход в той же строке.
     * </ol>
     *
     * <p>Бизнес-отказ возвращается как значение, а не исключение: исключение откатило бы запись
     * отказа вместе с маркером. Инфраструктурные ошибки (БД, optimistic lock) летят наружу и
     * откатывают всё — исход не записан, будет повтор.
     */
    @Override
    @Transactional
    public TransferResolution transfer(
            UUID transferId, UUID fromAccountId, UUID toAccountId, BigDecimal amount) {
        if (transferId == null) {
            // Без ключа идемпотентности решение некуда записать; это битый контракт, не отказ.
            throw new IllegalArgumentException("transferId is required");
        }
        if (!idempotencyService.claim(transferId)) {
            return TransferResolution.replay(idempotencyService.storedDecision(transferId));
        }

        Optional<String> rejection = validateRequest(fromAccountId, toAccountId, amount);
        Account fromAccount = null;
        Account toAccount = null;
        if (rejection.isEmpty()) {
            fromAccount = accountRepository.findById(fromAccountId).orElse(null);
            toAccount = accountRepository.findById(toAccountId).orElse(null);
            rejection =
                    validateAccounts(fromAccountId, fromAccount, toAccountId, toAccount, amount);
        }
        if (rejection.isPresent()) {
            idempotencyService.record(transferId, TransferDecision.FAILED, rejection.get());
            return TransferResolution.rejected(rejection.get());
        }

        fromAccount.withdraw(amount);
        toAccount.deposit(amount);
        idempotencyService.record(transferId, TransferDecision.COMPLETED, null);
        return TransferResolution.completed();
    }

    private static Optional<String> validateRequest(
            UUID fromAccountId, UUID toAccountId, BigDecimal amount) {
        if (fromAccountId == null || toAccountId == null) {
            return Optional.of("Transfer and account IDs are required");
        }
        if (fromAccountId.equals(toAccountId)) {
            return Optional.of("Cannot transfer to the same account");
        }
        if (amount == null || amount.signum() <= 0 || amount.stripTrailingZeros().scale() > 4) {
            // Событие не проходит REST-валидацию продьюсера: консьюмер проверяет контракт сам,
            // иначе NUMERIC(19,4) молча округлит баланс.
            return Optional.of("Amount must be positive with at most 4 decimal places");
        }
        return Optional.empty();
    }

    private static Optional<String> validateAccounts(
            UUID fromAccountId,
            Account fromAccount,
            UUID toAccountId,
            Account toAccount,
            BigDecimal amount) {
        if (fromAccount == null) {
            return Optional.of("Account not found with ID: " + fromAccountId);
        }
        if (toAccount == null) {
            return Optional.of("Account not found with ID: " + toAccountId);
        }
        if (!fromAccount.getCurrency().equalsIgnoreCase(toAccount.getCurrency())) {
            return Optional.of("Account currencies must match");
        }
        if (fromAccount.getBalance().compareTo(amount) < 0) {
            return Optional.of("Insufficient funds on account " + fromAccountId);
        }
        return Optional.empty();
    }
}
