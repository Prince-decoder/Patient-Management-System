package com.ashu.authservice.Service;

import com.ashu.authservice.Config.SecurityConfig;
import com.ashu.authservice.Model.User;
import com.ashu.authservice.Model.UserRequestDTO;
import com.ashu.authservice.Repository.UserRepository;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.ResponseEntity;
import org.springframework.security.crypto.bcrypt.BCryptPasswordEncoder;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.stereotype.Service;

import java.util.Optional;

@Service
public class UserService {

    private final PasswordEncoder passwordEncoder;
    private final UserRepository userRepository;

    public UserService(PasswordEncoder passwordEncoder, UserRepository userRepository) {
        this.passwordEncoder = passwordEncoder;
        this.userRepository = userRepository;
    }
    public Optional<User> findByEmail(String email) {

        return userRepository.findByEmail(email);
    }

    public ResponseEntity<String> createUser(UserRequestDTO userRequestDTO) {
        User user = new User();
        user.setEmail(userRequestDTO.getEmail());
        user.setPassword(passwordEncoder.encode(userRequestDTO.getPassword()));
        user.setRole(userRequestDTO.getRole());
        try {
            userRepository.save(user);
            return ResponseEntity.ok().body(user.toString());
        }catch (Exception e) {
            return ResponseEntity.badRequest().body("Issue with database connection");
        }
    }
}
