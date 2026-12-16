package com.ashu.patientservice.Service;

import com.ashu.patientservice.Controller.PatientRequestDTO;
import com.ashu.patientservice.DTO.PatientDTO;
import com.ashu.patientservice.Exception.EmailAlreadyExitsException;
import com.ashu.patientservice.Exception.PatientNotFoundException;
import com.ashu.patientservice.Model.Patient;
import com.ashu.patientservice.Repository.PatientRepository;
import com.ashu.patientservice.grpc.BillingServiceGrpcClient;
import com.ashu.patientservice.kafka.KafkaProducer;
import com.ashu.patientservice.mapper.PatientMapper;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;
import org.yaml.snakeyaml.events.Event;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

@Service
public class PatientService {

    private PatientRepository patientRepository;
    private final BillingServiceGrpcClient billingServiceGrpcClient;
    private final KafkaProducer kafkaProducer;

    PatientService(PatientRepository patientRepository,
                   BillingServiceGrpcClient billingServiceGrpcClient,
                   KafkaProducer kafkaProducer)

    {
        this.patientRepository = patientRepository;
        this.billingServiceGrpcClient = billingServiceGrpcClient;
        this.kafkaProducer = kafkaProducer;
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

        billingServiceGrpcClient.createBillingAccount(newPatient.getId().toString(),newPatient.getName(),newPatient.getEmail());

        kafkaProducer.sendEvent(newPatient);

        return PatientMapper.toPatientDTO(newPatient);
    }

    public PatientDTO updatePatient(UUID id, PatientRequestDTO patient)
    {
        Patient update= patientRepository.findById(id).orElseThrow(()->new PatientNotFoundException("Patient doesn't exists with id :"+id));
        if(patientRepository.existsByEmailAndIdNot(patient.getEmail(),id))
        {
            throw new EmailAlreadyExitsException("A patient already exists with :"+ update.getEmail());
        }
        Patient updatedPatient = PatientMapper.updatingPatient(update,patient);
        patientRepository.save(updatedPatient);
        return PatientMapper.toPatientDTO(updatedPatient);
    }

    public void deletePatient(UUID id)
    {
        patientRepository.deleteById(id);
    }
}
