package com.ashu.patientservice.Service;

import com.ashu.patientservice.Controller.PatientRequestDTO;
import com.ashu.patientservice.DTO.PatientDTO;
import com.ashu.patientservice.Exception.EmailAlreadyExitsException;
import com.ashu.patientservice.Model.Patient;
import com.ashu.patientservice.Repository.PatientRepository;
import com.ashu.patientservice.mapper.PatientMapper;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.List;

@Service
public class PatientService {

    private PatientRepository patientRepository;

    PatientService(PatientRepository patientRepository)
    {
        this.patientRepository = patientRepository;
    }

    public List<PatientDTO> getPatients()
    {
        List<Patient> patients = patientRepository.findAll();
        List<PatientDTO> patientDTOList = new ArrayList<>();

//        Method-1
//        List<PatientDTO> patientListDTO= patients.stream().map(patient -> PatientMapper.toPatientDTO(patient)
//        ).toList();
        patients.forEach(patient ->
        {
            patientDTOList.add(PatientMapper.toPatientDTO(patient));
        });
        return patientDTOList;
    }

    public PatientDTO setPatient(PatientRequestDTO patient)
    {
        if(patientRepository.existsByEmail(patient.getEmail())){
            throw new EmailAlreadyExitsException("A patient with this email exists"+ patient.getEmail());
        }
        Patient newPatient = patientRepository.save(PatientMapper.toPatient(patient));
        return PatientMapper.toPatientDTO(newPatient);
    }
}
