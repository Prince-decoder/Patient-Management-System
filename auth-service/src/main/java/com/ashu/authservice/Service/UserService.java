package com.ashu.authservice.Service;

import com.ashu.authservice.Model.User;
import com.ashu.authservice.Repository.UserRepository;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import java.util.Optional;

@Service
public class UserService {

    @Autowired
    private UserRepository userRepository;
    public Optional<User> findByEmail(String email) {

        return userRepository.findByEmail(email);
    }
}
