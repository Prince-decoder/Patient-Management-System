package com.ashu.authservice.Controller;

import com.ashu.authservice.DTO.LoginRequestDTO;
import com.ashu.authservice.DTO.LoginResponseDTO;
import com.ashu.authservice.Service.AuthService;
import io.swagger.v3.oas.annotations.Operation;
import jakarta.validation.Valid;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.Optional;

@RestController
public class AuthController {

    @Autowired
    private AuthService authService;

    @Operation(summary = "for generation of tokken")
    @PostMapping("/login")
    public ResponseEntity<LoginResponseDTO> login(@RequestBody @Valid LoginRequestDTO loginRequestDTO) {

        Optional<String> tokenOptional = authService.authenticate(loginRequestDTO);

        if(tokenOptional.isEmpty())
        {
            return new ResponseEntity<>(HttpStatus.UNAUTHORIZED);
        }
        String token = tokenOptional.get();
        LoginResponseDTO loginResponseDTO = new LoginResponseDTO(token);

        return ResponseEntity.ok(loginResponseDTO);
    }


}
