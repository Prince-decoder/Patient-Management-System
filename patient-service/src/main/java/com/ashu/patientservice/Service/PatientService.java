package com.ashu.patientservice.Service;

import com.ashu.patientservice.Repository.PatientRepository;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

@Service
public class PatientService {

    private PatientRepository patientRepository;

    @Autowired
    PatientService(PatientRepository patientRepository)
    {
        this.patientRepository = patientRepository;
    }
}
