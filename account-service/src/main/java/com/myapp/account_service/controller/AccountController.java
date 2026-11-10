package com.myapp.account_service.controller;

import com.myapp.account_service.dto.request.AccountCreateRequestDto;
import com.myapp.account_service.dto.request.DepositRequestDto;
import com.myapp.account_service.dto.request.WithdrawRequestDto;
import com.myapp.account_service.dto.response.AccountResponseDto;
import com.myapp.account_service.dto.response.BalanceSumResponseDto;
import com.myapp.account_service.service.AccountService;
import jakarta.validation.Valid;
import java.net.URI;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1")
@RequiredArgsConstructor
public class AccountController {

    private final AccountService accountService;

    @GetMapping("/accounts/{id}")
    public ResponseEntity<AccountResponseDto> getAccountById(@PathVariable UUID id) {
        return ResponseEntity.ok().body(accountService.getAccountById(id));
    }

    @GetMapping("/accounts/balance_sum")
    public ResponseEntity<BalanceSumResponseDto> getBalanceSum() {
        return ResponseEntity.ok().body(accountService.getBalanceSum());
    }

    @PostMapping("/accounts")
    public ResponseEntity<AccountResponseDto> createAccount(
            @RequestBody @Valid AccountCreateRequestDto accountCreateRequest) {
        AccountResponseDto createdAccount = accountService.createAccount(accountCreateRequest);
        URI location = URI.create("/api/v1/accounts/" + createdAccount.id());
        return ResponseEntity.created(location).body(createdAccount);
    }

    @PostMapping("/accounts/{id}/withdraw")
    public ResponseEntity<AccountResponseDto> withdraw(
            @RequestBody @Valid WithdrawRequestDto withdrawRequestDto, @PathVariable UUID id) {
        AccountResponseDto updatedAccount = accountService.withdraw(id, withdrawRequestDto);
        return ResponseEntity.ok().body(updatedAccount);
    }

    @PostMapping("/accounts/{id}/deposit")
    public ResponseEntity<AccountResponseDto> deposit(
            @RequestBody @Valid DepositRequestDto depositRequestDto, @PathVariable UUID id) {
        AccountResponseDto updatedAccount = accountService.deposit(id, depositRequestDto);
        return ResponseEntity.ok().body(updatedAccount);
    }
}
